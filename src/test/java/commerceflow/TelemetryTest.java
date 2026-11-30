package commerceflow;

import java.nio.file.*;
import java.util.List;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.api.common.AttributeKey;

public final class TelemetryTest {
    public static void main(String[] args) throws Exception {
        var exporter=InMemorySpanExporter.create();
        try(var provider=SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
            var lines=Files.lines(Path.of(args[0]))) {
            GlobalOpenTelemetry.set(OpenTelemetrySdk.builder().setTracerProvider(provider).build());
            var event=Event.parse(lines.findFirst().orElseThrow());
            if(Ledger.applyWithRetry(List.of(event),true)!=0)throw new AssertionError("Expected already committed source row");
            var spans=exporter.getFinishedSpanItems();
            if(spans.size()!=1)throw new AssertionError("Expected one completed span");
            var span=spans.getFirst();
            if(!span.getName().equals("ledger.apply_batch") ||
                !Long.valueOf(0).equals(span.getAttributes().get(AttributeKey.longKey("commerceflow.new_rows"))) ||
                !Long.valueOf(1).equals(span.getAttributes().get(AttributeKey.longKey("commerceflow.batch.size"))))
                throw new AssertionError("Unexpected span attributes");
            System.out.println("OpenTelemetry batch span verified with real duplicate replay");
        }
    }
}
