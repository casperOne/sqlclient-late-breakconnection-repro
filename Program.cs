using System.Diagnostics;
using System.Reflection;
using Microsoft.Data.SqlClient;
using SqlClientLateBreakRepro;

// Repro: SqlClient's timeout timer closes a SqlConnection that the
// caller has already closed and opened again.
//
// Usage:
//   dotnet run -c Release -- "<connection string>" [options]
//
// The connection string can also come from the
// REPRO_CONNECTION_STRING environment variable. Any SQL Server works;
// no database objects are needed. Its Data Source must be host or
// host,port (TCP); the repro points SqlClient at a local proxy that
// forwards to it.
//
// Options:
//   --runs N        how many times to run the scenario (default 1)
//   --during-open   let the timer's close go on while the reopen is
//                   still pending, instead of after it completed
//   --no-hold       don't pause the timer's close; run the plain race
//   --pooled        use connection pooling (default: Pooling=false)
//   --mars          turn MultipleActiveResultSets on
//   --sync-open     with --during-open, reopen with Open() instead of
//                   OpenAsync()
//   --load N        keep N threads spinning, to load the CPU

var options = Options.Parse(args);

if (options.ConnectionString is null)
{
    Console.Error.WriteLine(
        "Pass a connection string, or set REPRO_CONNECTION_STRING.");
    return 2;
}

using var load = new CpuLoad(options.LoadThreads);

Console.WriteLine(
    $"Microsoft.Data.SqlClient "
    + typeof(SqlConnection).Assembly
        .GetCustomAttribute<AssemblyInformationalVersionAttribute>()
        ?.InformationalVersion.Split('+')[0]
    + $", .NET {Environment.Version}, {Environment.ProcessorCount} CPUs");
Console.WriteLine(
    $"Mode: {(options.Hold ? options.DuringOpen ? "hold, release during reopen" : "hold, release after reopen" : "no hold")}"
    + $", pooled: {options.Pooled}, MARS: {options.Mars}"
    + $", load threads: {options.LoadThreads}");
Console.WriteLine();

var tally = new Dictionary<string, int>();

for (var run = 1; run <= options.Runs; run++)
{
    var outcome = await Scenario.RunAsync(options, run);

    tally[outcome] = tally.GetValueOrDefault(outcome) + 1;
    Console.WriteLine();
}

Console.WriteLine("Summary:");

foreach (var (outcome, count) in tally.OrderByDescending(pair => pair.Value))
    Console.WriteLine($"  {count} of {options.Runs}: {outcome}");

return 0;

static class Scenario
{
    public const string Reproduced =
        "REPRODUCED: the timer closed the reopened connection";

    public const string CancelledOpen =
        "REPRODUCED: the timer's close failed the pending reopen";

    public const string CloseDidNothing =
        "REPRODUCED: our Close() returned with the connection still Open (the timer was closing it), so Open() failed";

    public const string NotHeld =
        "SqlClient broke the connection on the caller's flow, so nothing was paused";

    public const string NoLateClose =
        "no late close: the reopened connection stayed open";

    public static async Task<string> RunAsync(Options options, int run)
    {
        var target = new SqlConnectionStringBuilder(options.ConnectionString);
        var (host, port) = ParseDataSource(target.DataSource);

        await using var proxy = new StallingProxy(host, port);

        var builder = new SqlConnectionStringBuilder(options.ConnectionString)
        {
            DataSource = $"tcp:127.0.0.1,{proxy.Port}",
            Pooling = options.Pooled,
            MultipleActiveResultSets = options.Mars,
            // A pool of this run's own.
            ApplicationName = $"SqlClientLateBreakRepro {Guid.NewGuid():N}",
        };

        var clock = Stopwatch.StartNew();

        void Log(string message) =>
            Console.WriteLine(
                $"[run {run}] {clock.Elapsed.TotalSeconds,6:F2}s "
                + $"thread {Environment.CurrentManagedThreadId,3}  {message}");

        await using var connection = new SqlConnection(builder.ConnectionString);

        // Set once we have reopened the connection ourselves. Any
        // close after that is not ours.
        var watching = false;
        var lateClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously);

        // Disposed before the connection is, so the close that
        // disposing makes isn't logged.
        using var quiet = new Quiet();

        connection.StateChange += (_, e) =>
        {
            if (quiet.IsOn)
                return;

            Log($"StateChange {e.OriginalState} -> {e.CurrentState}");

            if (e.CurrentState == System.Data.ConnectionState.Closed
                && Volatile.Read(ref watching))
                lateClose.TrySetResult();
        };

        await connection.OpenAsync();
        Log($"Opened (proxy connections: {proxy.Accepted})");

        using var hold = options.Hold ? new TimerCloseHold() : null;
        var callerBrokeIt = false;

        // 1. The server stops answering, and a command times out.
        proxy.Silence();
        Log("Proxy silenced; running 'select 1' with CommandTimeout = 1");

        try
        {
            await using var command = new SqlCommand("select 1", connection)
            {
                CommandTimeout = 1,
            };

            await command.ExecuteScalarAsync();
            Log("Command returned (unexpected)");
        }
        catch (Exception exception)
        {
            Log($"Command failed: {Describe(exception)}");
        }

        Log($"Connection state after the failure: {connection.State}");

        if (hold is not null)
        {
            // 2. Wait until SqlClient's timer is about to close the
            // connection (it is paused at the start of that Close).
            var waited = await Task.WhenAny(
                hold.Held, Task.Delay(TimeSpan.FromSeconds(15)));

            if (hold.CallerBrokeIt)
            {
                // The caller's read of the dead socket got there first,
                // so SqlClient broke the connection on the caller's flow
                // and nothing was paused. Go on anyway: the timer may
                // still close the connection a second time.
                Log("SqlClient broke the connection on the caller's flow; nothing is paused");
                callerBrokeIt = true;
            }
            else if (waited != hold.Held)
            {
                Log("Timer's close never started");
                return "not set up: the timer's close never started";
            }

            else
                Log($"Timer's close is paused on thread {hold.HeldThread}");
        }

        // 3. Retry logic: close the same SqlConnection and open it again.
        connection.Close();
        Log($"Closed by us; state: {connection.State}");

        // If the timer's close is already running, our Close() returns
        // at once and leaves the connection Open (it is busy), and
        // Open() then throws.
        var closeDidNothing = connection.State != System.Data.ConnectionState.Closed;

        if (options.DuringOpen && hold is not null && !callerBrokeIt)
        {
            proxy.HoldNewConnections();
            var before = proxy.Accepted;
            var open = options.SyncOpen
                ? Task.Run(connection.Open)
                : connection.OpenAsync();

            while (proxy.Accepted == before && !open.IsCompleted)
                await Task.Delay(10);

            Log("Reopen is pending; letting the timer's close go on");
            hold.Release();
            await Task.Delay(500);
            proxy.ReleaseNewConnections();

            try
            {
                await open;
                Volatile.Write(ref watching, true);
                Log($"Reopen completed; state: {connection.State}");
            }
            catch (Exception exception)
            {
                Log($"Reopen failed: {Describe(exception)}");
                return CancelledOpen;
            }
        }
        else
        {
            try
            {
                await connection.OpenAsync();
            }
            catch (Exception exception)
            {
                Log($"Reopen failed: {Describe(exception)}");
                return closeDidNothing ? CloseDidNothing : CancelledOpen;
            }

            Volatile.Write(ref watching, true);
            Log($"Reopened; state: {connection.State} (proxy connections: {proxy.Accepted})");

            // 4. The timer's close goes on.
            hold?.Release();
        }

        // 5. Did anything close our new, healthy connection?
        var closedLate = await Task.WhenAny(
            lateClose.Task, Task.Delay(TimeSpan.FromSeconds(8)));

        Log($"State now: {connection.State}");

        try
        {
            await using var command = new SqlCommand("select 1", connection)
            {
                CommandTimeout = 5,
            };

            var value = await command.ExecuteScalarAsync();
            Log($"'select 1' on the reopened connection returned {value}");
        }
        catch (Exception exception)
        {
            Log($"'select 1' on the reopened connection failed: {Describe(exception)}");
        }

        var outcome = closedLate == lateClose.Task ? Reproduced : NoLateClose;

        return callerBrokeIt ? $"{outcome} ({NotHeld})" : outcome;
    }

    private static string Describe(Exception exception) =>
        exception is SqlException sql
            ? $"SqlException {sql.Number}, class {sql.Class}: {First(sql.Message)}"
            : $"{exception.GetType().Name}: {First(exception.Message)}";

    private static string First(string message) =>
        message.Split('\n')[0].Trim();

    private static (string Host, int Port) ParseDataSource(string dataSource)
    {
        var source = dataSource.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase)
            ? dataSource[4..]
            : dataSource;

        if (source.Contains('\\'))
            throw new NotSupportedException(
                "Use host or host,port as the Data Source; a named instance has no fixed port.");

        var parts = source.Split(',');

        return parts.Length == 1
            ? (parts[0], 1433)
            : (parts[0], int.Parse(parts[1]));
    }
}

sealed record Options(
    string? ConnectionString,
    int Runs,
    bool DuringOpen,
    bool Hold,
    bool Pooled,
    bool Mars,
    int LoadThreads,
    bool SyncOpen)
{
    public static Options Parse(string[] args)
    {
        var options = new Options(
            Environment.GetEnvironmentVariable("REPRO_CONNECTION_STRING"),
            Runs: 1,
            DuringOpen: false,
            Hold: true,
            Pooled: false,
            Mars: false,
            LoadThreads: 0,
            SyncOpen: false);

        for (var i = 0; i < args.Length; i++)
        {
            options = args[i] switch
            {
                "--runs" => options with { Runs = int.Parse(args[++i]) },
                "--during-open" => options with { DuringOpen = true },
                "--no-hold" => options with { Hold = false },
                "--pooled" => options with { Pooled = true },
                "--mars" => options with { Mars = true },
                "--sync-open" => options with { SyncOpen = true },
                "--load" => options with { LoadThreads = int.Parse(args[++i]) },
                var value => options with { ConnectionString = value },
            };
        }

        return options;
    }
}

// Threads that spin until disposed, to keep the CPU busy.
sealed class CpuLoad : IDisposable
{
    private volatile bool _stop;

    public CpuLoad(int threads)
    {
        for (var i = 0; i < threads; i++)
        {
            new Thread(() =>
            {
                while (!_stop)
                    Thread.SpinWait(1_000);
            })
            { IsBackground = true, Priority = ThreadPriority.Normal }.Start();
        }
    }

    public void Dispose() => _stop = true;
}

// Turns on when disposed.
sealed class Quiet : IDisposable
{
    private volatile bool _on;

    public bool IsOn => _on;

    public void Dispose() => _on = true;
}
