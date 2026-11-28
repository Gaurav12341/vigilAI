using Vigil.ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);
builder.AddVigilServiceDefaults("orchestrator");

var app = builder.Build();
app.MapVigilHealth();
app.Run();

/// <summary>Entry point; public so integration tests can host it via WebApplicationFactory.</summary>
public partial class Program;
