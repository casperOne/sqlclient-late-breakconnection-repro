using System.Diagnostics.Tracing;

namespace SqlClientLateBreakRepro;

// Pauses SqlClient's own close of a broken connection, on the thread
// that runs it, the way a busy machine can deschedule that thread.
//
// When a command's attention gets no answer, the timeout timer's
// continuation (TdsParserStateObject.OnTimeoutCore) calls
// SqlConnectionInternal.BreakConnection, which reads the SqlConnection
// that owns the internal connection and calls Close() on it. SqlClient
// traces both steps through its EventSource, on the thread doing the
// work:
//
//   "SqlInternalConnectionTds.BreakConnection ..."   (Trace keyword)
//   "SqlConnection.Close | API ..."                  (Scope keyword)
//
// EventListener.OnEventWritten runs synchronously on the thread that
// writes the event, so blocking in it blocks SqlClient right there.
// We block the thread that traced BreakConnection when it traces the
// start of Close: SqlClient has already picked the SqlConnection to
// close, and has not closed it yet. Nothing else is changed.
//
// Only a BreakConnection on another thread than the caller's is held.
// If SqlClient breaks the connection on the caller's own flow (the
// caller's read of the dead socket can get there first), nothing is
// held and CallerBrokeIt says so.
public sealed class TimerCloseHold : EventListener
{
    private const string SourceName =
        "Microsoft.Data.SqlClient.EventSource";

    // Trace (2) for BreakConnection, Scope (4) for Close.
    private const EventKeywords Keywords = (EventKeywords)(2 | 4);

    private const string BreakConnection =
        "SqlInternalConnectionTds.BreakConnection";

    private const string Close = "SqlConnection.Close | API";

    // Safety net, so a run that goes wrong never hangs for good.
    private static readonly TimeSpan MaxHold = TimeSpan.FromSeconds(30);

    // Marks the caller's flow.
    private static readonly AsyncLocal<TimerCloseHold?> Caller = new();

    private readonly TaskCompletionSource _held = new(
        TaskCreationOptions.RunContinuationsAsynchronously);

    private readonly TaskCompletionSource _released = new(
        TaskCreationOptions.RunContinuationsAsynchronously);

    // False while the base constructor runs: EventListener can call
    // OnEventSourceCreated and OnEventWritten before our constructor
    // body has run.
    private readonly bool _armed;

    private int _breakingThread;
    private int _holding;
    private int _callerBrokeIt;

    public TimerCloseHold()
    {
        Caller.Value = this;
        _armed = true;
    }

    // Completes when the timer's close is paused.
    public Task Held => _held.Task;

    // The managed thread ID that is paused, once Held completes.
    public int HeldThread => Volatile.Read(ref _breakingThread);

    // True if SqlClient broke the connection on the caller's flow, so
    // nothing was held.
    public bool CallerBrokeIt => Volatile.Read(ref _callerBrokeIt) == 1;

    // Lets the paused close go on.
    public void Release() => _released.TrySetResult();

    protected override void OnEventSourceCreated(EventSource eventSource)
    {
        if (eventSource.Name == SourceName)
            EnableEvents(eventSource, EventLevel.Verbose, Keywords);
    }

    protected override void OnEventWritten(EventWrittenEventArgs eventData)
    {
        if (!_armed || eventData.Payload is not [string message, ..])
            return;

        var thread = Environment.CurrentManagedThreadId;

        if (message.StartsWith(BreakConnection, StringComparison.Ordinal))
        {
            if (ReferenceEquals(Caller.Value, this))
            {
                Volatile.Write(ref _callerBrokeIt, 1);
                Interlocked.Exchange(ref _holding, 1);
                _released.TrySetResult();
                return;
            }

            Interlocked.CompareExchange(ref _breakingThread, thread, 0);
            return;
        }

        if (Volatile.Read(ref _breakingThread) == thread
            && !ReferenceEquals(Caller.Value, this)
            && message.StartsWith(Close, StringComparison.Ordinal)
            && Interlocked.Exchange(ref _holding, 1) == 0)
        {
            _held.TrySetResult();
            _released.Task.Wait(MaxHold);
        }
    }

    public override void Dispose()
    {
        if (ReferenceEquals(Caller.Value, this))
            Caller.Value = null;

        _released.TrySetResult();
        base.Dispose();
    }
}
