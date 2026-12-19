# SqlClient late BreakConnection repro

A small console app that reproduces a race in Microsoft.Data.SqlClient 7.1.2.

When a command times out against a server that has stopped answering, SqlClient's timeout timer breaks the connection and closes the `SqlConnection` that owns it (`TdsParserStateObject.OnTimeoutCore` calling `BreakConnection`). From what we can tell, the caller gets the timeout exception before that close has run. If the caller closes and reopens the same `SqlConnection` right away (as retry logic does), the timer's close can hit the reopened connection.

Nothing here needs a real failure. A local TCP proxy sits in front of any SQL Server and stops forwarding on cue, so the command never gets an answer, and neither does the attention SqlClient sends when it times out.

## What it does

1. Opens a `SqlConnection` through the proxy.
2. Silences the proxy and runs `select 1` with `CommandTimeout = 1`. About 6 seconds later (the 1 s timeout plus SqlClient's 5 s wait for the attention's answer) the command fails.
3. Closes the same `SqlConnection` and opens it again. The proxy forwards new connections as normal, so the open succeeds.
4. Checks whether anything closed the reopened connection, then runs `select 1` on it.

By default, step 3 runs while the timer's close is paused at its start (see below). With `--no-hold` nothing is paused, and it's just the race.

## Running it

You need the .NET 11 SDK and a SQL Server you can reach over TCP. No database objects are needed. A local container works:

```
docker run -d --name sql -e ACCEPT_EULA=Y -e "MSSQL_SA_PASSWORD=Repro!Passw0rd" -p 1433:1433 mcr.microsoft.com/mssql/server:2025-latest
```

Then:

```
dotnet run -c Release -- "Data Source=localhost,1433;User ID=sa;Password=Repro!Passw0rd;TrustServerCertificate=true"
```

The connection string can also come from the `REPRO_CONNECTION_STRING` environment variable. Its Data Source has to be `host` or `host,port`, since the app swaps in the proxy's address.

Options:

```
--runs N        run the scenario N times and print a summary (default 1)
--during-open   let the timer's close go on while the reopen is still pending
--sync-open     with --during-open, reopen with Open() instead of OpenAsync()
--no-hold       don't pause the timer's close; run the plain race
--load N        keep N threads spinning to load the CPU (use with --no-hold)
--pooled        turn pooling on (default is Pooling=false)
--mars          turn MultipleActiveResultSets on
```

## What you should see

A default run looks like this (thread 5 is the timer's thread):

```
Microsoft.Data.SqlClient 7.1.2, .NET 11.0.1, 4 CPUs
Mode: hold, release after reopen, pooled: False, MARS: False, load threads: 0

[run 1]   0.30s thread   5  StateChange Closed -> Open
[run 1]   0.30s thread   5  Opened (proxy connections: 1)
[run 1]   0.32s thread   5  Proxy silenced; running 'select 1' with CommandTimeout = 1
[run 1]   6.37s thread   6  Command failed: SqlException -2, class 11: Execution Timeout Expired.  The timeout period elapsed prior to completion of the operation or the server is not responding.
[run 1]   6.37s thread   6  Connection state after the failure: Open
[run 1]   6.37s thread   6  Timer's close is paused on thread 5
[run 1]   6.37s thread   6  StateChange Open -> Closed
[run 1]   6.37s thread   6  Closed by us; state: Closed
[run 1]   6.45s thread  10  StateChange Closed -> Open
[run 1]   6.45s thread  10  Reopened; state: Open (proxy connections: 2)
[run 1]   6.45s thread   5  StateChange Open -> Closed
[run 1]   6.45s thread  11  State now: Closed
[run 1]   6.45s thread  10  'select 1' on the reopened connection failed: InvalidOperationException: BeginExecuteReader requires an open and available Connection. The connection's current state is closed.

Summary:
  1 of 1: REPRODUCED: the timer closed the reopened connection
```

The connection we reopened, and never closed, ends up closed by the timer's thread.

With `--during-open`, the timer's close cancels the pending reopen instead. `OpenAsync()` throws `TaskCanceledException`, and `Open()` (with `--sync-open`) throws `InvalidOperationException: Internal DbConnection Error: 6`.

## How the pause works

`TimerCloseHold` is an `EventListener` on SqlClient's event source. `OnEventWritten` runs on the thread that writes the event, so blocking there blocks SqlClient at that point. It watches for the thread that traces `SqlInternalConnectionTds.BreakConnection`, and blocks that same thread when it traces `SqlConnection.Close | API`. At that point SqlClient has already picked the `SqlConnection` to close and hasn't closed it yet. Nothing else is changed; it stands in for a busy machine that deschedules the timer's thread there.

Sometimes the caller's own read of the dead socket gets there first, and SqlClient breaks the connection on the caller's flow (the command then fails with `NotSupportedException: This method may not be called when another read operation is pending.`). Nothing is paused in that case, and the run says so.

## Without the pause

`--no-hold` runs the same steps with nothing paused. The race still shows up on its own, mostly as a different failure: the caller's `Close()` returns while the timer's close is still running, the connection still reports `Open`, and the reopen throws `InvalidOperationException: The connection was not closed. The connection's current state is open.`

With `--load` keeping the CPU busy, we've also seen the timer's close land on the pending reopen with nothing paused, which throws `InvalidOperationException: Internal .NET Framework Data Provider error 18.`

## Our results

On Linux, 4 CPUs, .NET 11.0.1, Microsoft.Data.SqlClient 7.1.2, against SQL Server 2025 in a container.

With the pause:

- default: 75 of 75 runs failed with "The connection's current state is closed." (25 each with pooling off, pooling on, and pooling with MARS)
- `--during-open`: 25 of 25 runs, `OpenAsync()` threw `TaskCanceledException`
- `--during-open --sync-open`: 24 of 25 runs, `Open()` threw "Internal DbConnection Error: 6" (in the other run the caller broke the connection first, so nothing was paused)

Without the pause:

- `--no-hold`: 4 of 20 runs failed with "The connection was not closed."
- `--no-hold --load 2`, four processes at once: 36 of 120 runs failed with "The connection was not closed.", and 1 failed with "Internal .NET Framework Data Provider error 18."
