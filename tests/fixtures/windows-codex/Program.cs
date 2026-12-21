// Windows verifies that the direct child owns the AF_UNIX endpoint. Keep the
// listener in this executable and run the offline provider over private pipes.
using System;
using System.Diagnostics;
using System.Collections.Generic;
using System.Collections.Concurrent;
using System.Text.Json;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

class Program
{
    static readonly CancellationTokenSource Stop = new();
    static readonly string Root = AppContext.BaseDirectory;

    static Process Provider(string[] args, bool pipes)
    {
        var start = new ProcessStartInfo(File.ReadAllText(Path.Combine(Root, "python.txt"))) {
            UseShellExecute = false, RedirectStandardInput = pipes, RedirectStandardOutput = pipes
        };
        start.Environment.Remove("__PYVENV_LAUNCHER__");
        start.ArgumentList.Add("-B");
        start.ArgumentList.Add(Path.Combine(Root, "codex-fixture.py"));
        foreach (var arg in args) start.ArgumentList.Add(arg);
        return Process.Start(start);
    }

    static async Task<string> Receive(WebSocket ws)
    {
        var buffer = new byte[65536];
        using var body = new MemoryStream();
        while (body.Length < 4 * 1024 * 1024) {
            var frame = await ws.ReceiveAsync(new ArraySegment<byte>(buffer), Stop.Token);
            if (frame.MessageType == WebSocketMessageType.Close) {
                await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", Stop.Token);
                return null;
            }
            body.Write(buffer, 0, frame.Count);
            if (frame.EndOfMessage) return Encoding.UTF8.GetString(body.ToArray());
        }
        throw new InvalidDataException("Fixture message exceeds limit");
    }

    static Task Send(WebSocket ws, string value) =>
        ws.SendAsync(new ArraySegment<byte>(Encoding.UTF8.GetBytes(value)), WebSocketMessageType.Text, true, Stop.Token);

    // Keep one provider per listener so every client sees the same loaded threads.
    static readonly ConcurrentDictionary<int, WebSocket> Peers = new();
    static readonly SemaphoreSlim Writes = new(1, 1);
    static int nextChannel;

    static async Task Forward(Process child, int channel, string message)
    {
        await Writes.WaitAsync(Stop.Token);
        try {
            await child.StandardInput.WriteLineAsync(JsonSerializer.Serialize(new object[] { channel, message }));
        } finally {
            Writes.Release();
        }
    }

    static async Task Responses(Process child)
    {
        string line;
        while ((line = await child.StandardOutput.ReadLineAsync()) != null) {
            using var frame = JsonDocument.Parse(line);
            var data = frame.RootElement;
            if (!Peers.TryGetValue(data[0].GetInt32(), out var ws)) continue;
            var message = data[1].GetString();
            try {
                if (message == null) ws.Abort();
                else await Send(ws, message);
            } catch (WebSocketException) { ws.Abort(); }
            catch (ObjectDisposedException) { }
        }
    }

    static async Task Serve(Socket client, Process child)
    {
        using var stream = new NetworkStream(client, true);
        using var headers = new StreamReader(stream, Encoding.ASCII, false, 1024, true);
        var request = await headers.ReadLineAsync();
        if (request == null) return; // Listener identity probe.
        string key = null, line;
        while (!string.IsNullOrEmpty(line = await headers.ReadLineAsync()))
            if (line.StartsWith("Sec-WebSocket-Key:", StringComparison.OrdinalIgnoreCase))
                key = line.Substring(line.IndexOf(':') + 1).Trim();
        if (key == null) return;
        var accept = Convert.ToBase64String(SHA1.HashData(Encoding.ASCII.GetBytes(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")));
        await stream.WriteAsync(Encoding.ASCII.GetBytes(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"));
        using var ws = WebSocket.CreateFromStream(stream, true, null, TimeSpan.FromSeconds(30));
        if (request.StartsWith("GET /daemon/shutdown ")) {
            var pid = Environment.ProcessId.ToString();
            if (await Receive(ws) == pid) {
                await Send(ws, pid);
                await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "", Stop.Token);
                Stop.Cancel();
            }
            return;
        }
        var channel = Interlocked.Increment(ref nextChannel);
        Peers[channel] = ws;
        try {
            string message;
            while ((message = await Receive(ws)) != null) await Forward(child, channel, message);
        } finally {
            Peers.TryRemove(channel, out _);
            if (!Stop.IsCancellationRequested) await Forward(child, channel, null);
        }
    }

    static async Task<int> Main(string[] args)
    {
        var endpoint = Environment.GetEnvironmentVariable("CODEX_DAEMON_SHUTDOWN_SOCKET");
        if (endpoint == null || !args.Contains("unix://" + endpoint)) {
            using var child = Provider(args, false);
            await child.WaitForExitAsync();
            return child.ExitCode;
        }
        using var shared = Provider(new[] { "app-server", "--listen", "multiplex://" }, true);
        shared.EnableRaisingEvents = true;
        shared.Exited += (_, _) => Stop.Cancel();
        var responses = Responses(shared);
        using var listener = new Socket(AddressFamily.Unix, SocketType.Stream, ProtocolType.Unspecified);
        listener.Bind(new UnixDomainSocketEndPoint(endpoint));
        listener.Listen(8);
        async Task Handle(Socket client)
        {
            using (client) {
                try { await Serve(client, shared); }
                catch (WebSocketException) { }
                catch (IOException) { }
                catch (OperationCanceledException) when (Stop.IsCancellationRequested) { }
            }
        }

        // The shared gateway keeps its upstream connection open during shutdown.
        var clients = new List<Task>();
        using var registration = Stop.Token.Register(listener.Dispose);
        try {
            while (!Stop.IsCancellationRequested)
                clients.Add(Handle(await listener.AcceptAsync()));
        } catch (Exception) when (Stop.IsCancellationRequested) { }
        try {
            await Task.WhenAll(clients);
        } finally {
            shared.StandardInput.Close();
            if (!shared.WaitForExit(3000)) shared.Kill();
            await shared.WaitForExitAsync();
            await responses;
        }
        return shared.ExitCode;
    }
}
