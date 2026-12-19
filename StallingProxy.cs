using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;

namespace SqlClientLateBreakRepro;

// A loopback TCP proxy in front of a real SQL Server.
//
// Silence() makes every connection opened so far stop forwarding in
// both directions, while keeping both sockets open. A command sent on
// one of those connections never gets an answer, and neither does the
// attention (cancel) that SqlClient sends when the command times out.
// This is what a server that has stopped answering looks like to the
// client. Connections opened after Silence() are forwarded as normal.
//
// HoldNewConnections() makes connections accepted from then on wait
// before anything they send reaches the server, until
// ReleaseNewConnections(). That keeps an Open() pending for as long
// as we need.
public sealed class StallingProxy : IAsyncDisposable
{
    private readonly TcpListener _listener;
    private readonly string _targetHost;
    private readonly int _targetPort;
    private readonly ConcurrentBag<TcpClient> _sockets = [];
    private readonly ConcurrentBag<CancellationTokenSource> _silences = [];
    private readonly CancellationTokenSource _stopping = new();

    private volatile TaskCompletionSource _newConnectionsReleased =
        Completed();

    private int _accepted;

    public StallingProxy(string targetHost, int targetPort)
    {
        _targetHost = targetHost;
        _targetPort = targetPort;
        _listener = new TcpListener(IPAddress.Loopback, 0);
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _ = Task.Run(AcceptLoopAsync);
    }

    public int Port { get; }

    // How many client connections the proxy has accepted.
    public int Accepted => Volatile.Read(ref _accepted);

    public void Silence()
    {
        foreach (var silence in _silences)
            silence.Cancel();
    }

    public void HoldNewConnections() =>
        _newConnectionsReleased = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously);

    public void ReleaseNewConnections() =>
        _newConnectionsReleased.TrySetResult();

    private async Task AcceptLoopAsync()
    {
        while (!_stopping.IsCancellationRequested)
        {
            TcpClient client;

            try
            {
                client = await _listener.AcceptTcpClientAsync(
                    _stopping.Token);
            }
            catch (Exception)
            {
                return;
            }

            Interlocked.Increment(ref _accepted);

            var server = new TcpClient();
            _sockets.Add(client);
            _sockets.Add(server);

            var silence = new CancellationTokenSource();
            _silences.Add(silence);

            var released = _newConnectionsReleased.Task;

            _ = Task.Run(async () =>
            {
                try
                {
                    await released;
                    await server.ConnectAsync(_targetHost, _targetPort);
                }
                catch (Exception)
                {
                    client.Close();
                    return;
                }

                _ = PumpAsync(client, server, silence.Token);
                _ = PumpAsync(server, client, silence.Token);
            });
        }
    }

    // Copies bytes from one side to the other. Once silenced, it keeps
    // reading (so the sender's writes still succeed) and drops what it
    // reads.
    private static async Task PumpAsync(
        TcpClient from,
        TcpClient to,
        CancellationToken silence)
    {
        var buffer = new byte[81_920];

        try
        {
            var source = from.GetStream();
            var target = to.GetStream();

            while (true)
            {
                var read = await source.ReadAsync(buffer);

                if (read == 0)
                    return;

                if (!silence.IsCancellationRequested)
                    await target.WriteAsync(buffer.AsMemory(0, read));
            }
        }
        catch (Exception)
        {
            // One side went away.
        }
    }

    private static TaskCompletionSource Completed()
    {
        var completed = new TaskCompletionSource();
        completed.SetResult();
        return completed;
    }

    public ValueTask DisposeAsync()
    {
        _stopping.Cancel();
        _listener.Stop();
        ReleaseNewConnections();

        foreach (var socket in _sockets)
        {
            try
            {
                socket.Close();
            }
            catch (Exception)
            {
                // Already closed.
            }
        }

        return ValueTask.CompletedTask;
    }
}
