using System.ClientModel;
using A2A;
using A2A.AspNetCore;
using Microsoft.Extensions.AI;
using OpenAI;
using Vigil.DlqAgent;
using Vigil.DlqAgent.A2A;
using Vigil.DlqAgent.Tools;
using Vigil.DlqAgent.Triage;
using Vigil.ServiceDefaults;

var builder = WebApplication.CreateBuilder(args);
builder.AddVigilServiceDefaults("dlq-agent", new VigilServiceOptions
{
    // invoke_agent span + GenAI client spans (OTel GenAI semantic conventions via Microsoft.Extensions.AI).
    ActivitySources = [DlqAgentTelemetry.Name, LlmSource],
});

var options = DlqAgentOptions.FromConfiguration(builder.Configuration);
System.ComponentModel.DataAnnotations.Validator.ValidateObject(options, new(options), validateAllProperties: true);
builder.Services.AddSingleton(options);
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton(_ => BundleValidator.Load());
builder.Services.AddHttpClient(McpDlqToolboxFactory.HttpClientName, c => c.Timeout = TimeSpan.FromSeconds(60));
builder.Services.AddSingleton<IDlqToolboxFactory, McpDlqToolboxFactory>();
builder.Services.AddSingleton<IChatClient>(_ =>
{
    // OpenAI-compatible client against the LiteLLM proxy; the agent never holds provider keys.
    var client = new OpenAI.Chat.ChatClient(options.LlmModel, new ApiKeyCredential(options.LlmApiKey), new OpenAIClientOptions
    {
        Endpoint = new Uri(options.LlmBaseUrl, "/v1"),
        NetworkTimeout = TimeSpan.FromSeconds(options.LlmTimeoutSeconds),
    });
    return client.AsIChatClient().AsBuilder().UseOpenTelemetry(sourceName: LlmSource).Build();
});
builder.Services.AddSingleton<IFixAdvisor, LlmFixAdvisor>();
builder.Services.AddSingleton<DlqTriage>();

var card = new AgentCard
{
    Name = "dlq-agent",
    Description = "Vigil DLQ triage: samples a dead-letter topic through mcp-tools, clusters failures, proposes a declarative fix per cluster and validates it on the sample. Read-only.",
    Version = "1.0.0",
    SupportedInterfaces = [new AgentInterface { Url = new Uri(options.PublicUrl, "/a2a").ToString(), ProtocolBinding = "JSONRPC", ProtocolVersion = "1.0" }],
    DefaultInputModes = ["application/json"],
    DefaultOutputModes = ["application/json"],
    Capabilities = new AgentCapabilities { Streaming = false, PushNotifications = false },
    Skills =
    [
        new AgentSkill
        {
            Id = "dlq-triage",
            Name = "DLQ triage",
            Description = "Input: a DlqTriageRequest data part. Output: AgentStep artifacts and one DlqFix artifact per failure cluster.",
            Tags = ["dlq", "kafka", "triage"],
        },
    ],
};
builder.Services.AddA2AAgent<DlqAgentHandler>(card);

var app = builder.Build();
app.MapVigilHealth();
app.MapA2A("/a2a");
app.MapWellKnownAgentCard(card);
app.Run();

/// <summary>Entry point; public so integration tests can host it via WebApplicationFactory.</summary>
public partial class Program
{
    internal const string LlmSource = "Vigil.DlqAgent.Llm";
}
