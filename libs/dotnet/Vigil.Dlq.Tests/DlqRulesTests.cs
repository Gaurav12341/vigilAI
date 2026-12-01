using System.Text.Json.Nodes;
using Vigil.Contracts;
using static Vigil.Dlq.Tests.DlqTestData;

namespace Vigil.Dlq.Tests;

public sealed class ErrorSignatureTests
{
    [Fact]
    public void SameFailureOnDifferentMessagesHasOneSignature()
    {
        var signatures = Enumerable.Range(0, 20).Select(i => ErrorSignature.Compute(DeadLetter(i, Drifted(i)))).Distinct().ToList();

        Assert.Single(signatures);
        Assert.StartsWith("deserialization | ", signatures[0], StringComparison.Ordinal);
    }

    [Fact]
    public void DifferentFailuresHaveDifferentSignatures()
    {
        var drift = ErrorSignature.Compute(DeadLetter(1, Drifted(1)));
        var invalid = Enumerable.Range(0, 10).Select(i => ErrorSignature.Compute(DeadLetter(i, Invalid(i)))).Distinct().ToList();

        Assert.Single(invalid);
        Assert.StartsWith("validation | ", invalid[0], StringComparison.Ordinal);
        Assert.NotEqual(drift, invalid[0]);
    }

    [Fact]
    public void ShapeSeparatesSameErrorOnDifferentPayloads()
    {
        var a = ErrorSignature.Compute(DeadLetter(1, Valid(1), "timeout", "downstream call timed out after 1000 ms"));
        var b = ErrorSignature.Compute(DeadLetter(2, Drifted(2), "timeout", "downstream call timed out after 1500 ms"));

        Assert.NotEqual(a, b);
        Assert.Contains("timed out after <v> ms", a, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("item SKU-123: quantity must be >= 1 (was -1)", "item <v>: quantity must be >= <v> (was <v>)")]
    [InlineData("Path: $.customer_id | LineNumber: 0 | BytePositionInLine: 85.", "Path: $.customer_id | LineNumber: <v> | BytePositionInLine: <v>")]
    [InlineData("order 0195a5c3-2b1e-7c39-9a1d-2f3b4c5d6e7f has \"weird\" value", "order <id> has \"<v>\" value")]
    public void NormalizeMasksVariableParts(string raw, string expected) =>
        Assert.Equal(expected, ErrorSignature.Normalize(raw));

    [Fact]
    public void ShapeHashHandlesEmptyAndBrokenPayloads()
    {
        Assert.Equal(PayloadShape.Empty, PayloadShape.Hash(""));
        Assert.Equal(PayloadShape.Unparseable, PayloadShape.Hash("{not json"));
        Assert.Equal(PayloadShape.Hash(Valid(1)), PayloadShape.Hash(Valid(2)));
        Assert.Contains("items[].unit_price", PayloadShape.Paths(JsonNode.Parse(Drifted(1))));
    }
}

public sealed class JsonTransformTests
{
    [Fact]
    public void RenamesWithArrayWildcard()
    {
        var fix = DriftFix("unused");
        var result = JsonTransform.Apply(fix.Transform, JsonNode.Parse(Drifted(3))!);

        // Same fields and values as the original event (renamed fields move to the end of their object).
        Assert.True(JsonNode.DeepEquals(JsonNode.Parse(Valid(3)), result), result.ToJsonString());
    }

    [Fact]
    public void ApplyDoesNotMutateTheInput()
    {
        var input = JsonNode.Parse(Drifted(1))!;
        var before = input.ToJsonString();
        JsonTransform.Apply(DriftFix("x").Transform, input);
        Assert.Equal(before, input.ToJsonString());
    }

    [Fact]
    public void SetRemoveAndCast()
    {
        var doc = JsonNode.Parse("""{"a":"42","b":1,"c":{"d":"true"},"e":"x"}""")!;
        TransformOp[] ops =
        [
            new() { Op = TransformOpOp.Cast, Path = "/a", To = "integer" },
            new() { Op = TransformOpOp.Set, Path = "/b", Value = "\"one\"" },
            new() { Op = TransformOpOp.Cast, Path = "/c/d", To = "boolean" },
            new() { Op = TransformOpOp.Remove, Path = "/e" },
        ];

        var result = JsonTransform.Apply(ops, doc);

        Assert.True(JsonNode.DeepEquals(JsonNode.Parse("""{"a":42,"b":"one","c":{"d":true}}"""), result));
    }

    [Theory]
    [InlineData("rename", "/a", "/b/a", null, "same object")]
    [InlineData("rename", "/items/*", "/items/x", null, "not *")]
    [InlineData("cast", "/a", "date", null, "cast to")]
    [InlineData("set", "/a", null, "{bad", "not valid JSON")]
    [InlineData("remove", "a", null, null, "JSON Pointer")]
    public void RejectsMalformedOps(string op, string path, string? to, string? value, string expected)
    {
        var parsed = Enum.Parse<TransformOpOp>(op, ignoreCase: true);
        var error = JsonTransform.Check([new TransformOp { Op = parsed, Path = path, To = to, Value = value }]);

        Assert.NotNull(error);
        Assert.Contains(expected, error, StringComparison.Ordinal);
    }

    [Fact]
    public void RejectsTooManyOps()
    {
        var ops = Enumerable.Range(0, JsonTransform.MaxOps + 1).Select(i => new TransformOp { Op = TransformOpOp.Remove, Path = $"/f{i}" }).ToList();
        Assert.Contains("at most", JsonTransform.Check(ops), StringComparison.Ordinal);
    }

    [Fact]
    public void RenameOntoExistingFieldFails()
    {
        var doc = JsonNode.Parse("""{"a":1,"b":2}""")!;
        Assert.Throws<TransformException>(() => JsonTransform.Apply([new TransformOp { Op = TransformOpOp.Rename, Path = "/a", To = "/b" }], doc));
    }

    [Fact]
    public void BadCastFails()
    {
        var doc = JsonNode.Parse("""{"a":"abc"}""")!;
        Assert.Throws<TransformException>(() => JsonTransform.Apply([new TransformOp { Op = TransformOpOp.Cast, Path = "/a", To = "integer" }], doc));
    }
}

public sealed class ReplayPlannerTests
{
    [Fact]
    public async Task DriftFixProducesSchemaValidPayloads()
    {
        var schema = await SchemaAsync();
        var messages = Enumerable.Range(0, 25).Select(i => DeadLetter(i, Drifted(i))).ToList();
        var fix = DriftFix(ErrorSignature.Compute(messages[0]));

        var plans = messages.Select(m => ReplayPlanner.Plan(m, [fix], schema)).ToList();

        Assert.All(plans, p => Assert.Equal(Disposition.Replay, p.Disposition));
        Assert.All(plans, p => Shopflow.Messaging.OrderPlacedSerializer.Parse(System.Text.Encoding.UTF8.GetBytes(p.Payload!)));
    }

    [Fact]
    public async Task ATransformThatLeavesTheMessageInvalidIsNotReplayed()
    {
        var schema = await SchemaAsync();
        var message = DeadLetter(1, Drifted(1));
        var fix = DriftFix(ErrorSignature.Compute(message));
        fix.Transform.RemoveAt(1); // items still carry unit_price

        var plan = ReplayPlanner.Plan(message, [fix], schema);

        Assert.Equal(Disposition.FixFailed, plan.Disposition);
        Assert.Null(plan.Payload);
        Assert.Contains("consumer schema", plan.Error, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RetryReplaysTheOriginalOnlyIfItIsValid()
    {
        var schema = await SchemaAsync();
        var timeout = DeadLetter(1, Valid(1), "downstream_timeout", "warehouse call timed out after 1000 ms");
        var fix = DriftFix(ErrorSignature.Compute(timeout));
        fix.FixType = DlqFixFixType.RetryWithBackoff;
        fix.Transform.Clear();

        var plan = ReplayPlanner.Plan(timeout, [fix], schema);

        Assert.Equal(Disposition.Replay, plan.Disposition);
        Assert.Equal(Valid(1), plan.Payload);
    }

    [Fact]
    public async Task QuarantineEscalateAndUnmatched()
    {
        var schema = await SchemaAsync();
        var invalid = DeadLetter(1, Invalid(1));
        var quarantine = DriftFix(ErrorSignature.Compute(invalid));
        quarantine.FixType = DlqFixFixType.Quarantine;
        quarantine.Transform.Clear();
        var drift = DeadLetter(2, Drifted(2));
        var escalate = DriftFix(ErrorSignature.Compute(drift));
        escalate.FixId = "fix-2";
        escalate.FixType = DlqFixFixType.SchemaEvolution;

        Assert.Equal(Disposition.Quarantine, ReplayPlanner.Plan(invalid, [quarantine, escalate], schema).Disposition);
        Assert.Equal(Disposition.LeaveForHuman, ReplayPlanner.Plan(drift, [quarantine, escalate], schema).Disposition);
        Assert.Equal(Disposition.Unmatched, ReplayPlanner.Plan(drift, [quarantine], schema).Disposition);
    }

    [Fact]
    public async Task SchemaChecksFormatsAndBounds()
    {
        var schema = await SchemaAsync();
        Assert.Empty(schema.Validate(Valid(1)));
        Assert.NotEmpty(schema.Validate(Invalid(1)));
        Assert.NotEmpty(schema.Validate(Drifted(1)));
        Assert.NotEmpty(schema.Validate(Valid(1).Replace("\"orderId\":\"", "\"orderId\":\"not-a-uuid", StringComparison.Ordinal)));
        Assert.NotEmpty(schema.Validate("{oops"));
    }
}
