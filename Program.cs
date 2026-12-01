// Serwer pośredniczący The Lounge (WebSocket).
//   /host?code=KX7QP  – gospodarz rejestruje pokój; dostaje {"r":"open","id":n}, {"r":"data","id":n,"d":"…"}, {"r":"close","id":n}
//                       i wysyła {"r":"data","id":n,"d":"…"} (do gościa n) albo {"r":"close","id":n}
//   /join?code=KX7QP  – gość; każda wiadomość tekstowa to jedna linia protokołu gry, przekazywana do gospodarza
// Ochrona: limity pokoi, gości, rozmiaru i częstotliwości wiadomości; bezczynne połączenia są zamykane.
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json.Nodes;

const int MaxRooms = 200, MaxGuests = 8, MaxMessage = 4096, MaxPerSecond = 40;
var idle = TimeSpan.FromMinutes(10);
const string Alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls($"http://0.0.0.0:{Environment.GetEnvironmentVariable("PORT") ?? "8080"}");
builder.Logging.SetMinimumLevel(LogLevel.Warning);
var app = builder.Build();
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(20) });

var rooms = new ConcurrentDictionary<string, Room>();

app.MapGet("/", () => Results.Text($"The Lounge relay • pokoje: {rooms.Count}"));

app.Map("/host", async (HttpContext ctx) =>
{
    var code = Code(ctx);
    if (!ctx.WebSockets.IsWebSocketRequest || code is null) { ctx.Response.StatusCode = 400; return; }
    if (rooms.Count >= MaxRooms) { ctx.Response.StatusCode = 503; return; }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
    var room = new Room(ws);
    if (!rooms.TryAdd(code, room)) { await Close(ws, "Kod pokoju jest zajęty"); return; }
    try
    {
        await Read(ws, async text =>
        {
            if (JsonNode.Parse(text) is not JsonObject m || (int?)m["id"] is not int id || !room.Guests.TryGetValue(id, out var guest)) return;
            if ((string?)m["r"] == "data" && (string?)m["d"] is string d) await guest.Send(d);
            else if ((string?)m["r"] == "close") await Close(guest.Ws, "Gospodarz zamknął połączenie");
        });
    }
    finally
    {
        rooms.TryRemove(new KeyValuePair<string, Room>(code, room));
        foreach (var g in room.Guests.Values) await Close(g.Ws, "Gospodarz opuścił stół");
    }
});

app.Map("/join", async (HttpContext ctx) =>
{
    var code = Code(ctx);
    if (!ctx.WebSockets.IsWebSocketRequest || code is null) { ctx.Response.StatusCode = 400; return; }
    using var ws = await ctx.WebSockets.AcceptWebSocketAsync();
    if (!rooms.TryGetValue(code, out var room)) { await Close(ws, "Nie ma pokoju o tym kodzie"); return; }
    if (room.Guests.Count >= MaxGuests) { await Close(ws, "Stół jest pełny"); return; }
    int id = Interlocked.Increment(ref room.NextId);
    var guest = new Peer(ws);
    room.Guests[id] = guest;
    try
    {
        await room.Host.Send(new JsonObject { ["r"] = "open", ["id"] = id }.ToJsonString());
        await Read(ws, text => room.Host.Send(new JsonObject { ["r"] = "data", ["id"] = id, ["d"] = text }.ToJsonString()));
    }
    finally
    {
        room.Guests.TryRemove(id, out _);
        try { await room.Host.Send(new JsonObject { ["r"] = "close", ["id"] = id }.ToJsonString()); } catch (Exception) { }
    }
});

app.Run();

// Kod pokoju: dokładnie 5 znaków z alfabetu gry (inaczej odrzucamy).
string? Code(HttpContext ctx)
{
    var c = ctx.Request.Query["code"].ToString().ToUpperInvariant();
    return c.Length == 5 && c.All(Alphabet.Contains) ? c : null;
}

// Czyta wiadomości tekstowe; za duże, za częste albo po długiej ciszy – zamyka połączenie.
async Task Read(WebSocket ws, Func<string, Task> onText)
{
    var buf = new byte[MaxMessage];
    var window = DateTime.UtcNow; int count = 0;
    while (ws.State == WebSocketState.Open)
    {
        using var cts = new CancellationTokenSource(idle);
        int len = 0;
        WebSocketReceiveResult r;
        do
        {
            if (len >= buf.Length) { await Close(ws, "Za długa wiadomość"); return; }
            try { r = await ws.ReceiveAsync(new ArraySegment<byte>(buf, len, buf.Length - len), cts.Token); }
            catch (Exception) { return; }
            if (r.MessageType == WebSocketMessageType.Close) { await Close(ws, ""); return; }
            len += r.Count;
        } while (!r.EndOfMessage);
        if (r.MessageType != WebSocketMessageType.Text) continue;
        if ((DateTime.UtcNow - window).TotalSeconds >= 1) { window = DateTime.UtcNow; count = 0; }
        if (++count > MaxPerSecond) { await Close(ws, "Za dużo wiadomości"); return; }
        try { await onText(Encoding.UTF8.GetString(buf, 0, len)); } catch (Exception) { }
    }
}

static async Task Close(WebSocket ws, string why)
{
    try
    {
        // Powód wysyłamy też jako zwykłą wiadomość błędu – pośrednicy (np. Cloudflare przed Render) gubią powód z ramki zamknięcia.
        if (why.Length > 0 && ws.State == WebSocketState.Open)
            await ws.SendAsync(Encoding.UTF8.GetBytes(new JsonObject { ["t"] = "error", ["msg"] = why }.ToJsonString()), WebSocketMessageType.Text, true, CancellationToken.None);
        if (ws.State is WebSocketState.Open or WebSocketState.CloseReceived) await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, why, CancellationToken.None);
    }
    catch (Exception) { }
}

sealed class Peer(WebSocket ws)
{
    public WebSocket Ws { get; } = ws;
    readonly SemaphoreSlim sending = new(1, 1);   // WebSocket nie pozwala na dwa równoczesne wysłania
    public async Task Send(string text)
    {
        await sending.WaitAsync();
        try { if (Ws.State == WebSocketState.Open) await Ws.SendAsync(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, true, CancellationToken.None); }
        finally { sending.Release(); }
    }
}

sealed class Room(WebSocket host)
{
    public Peer Host { get; } = new(host);
    public ConcurrentDictionary<int, Peer> Guests { get; } = new();
    public int NextId;
}
