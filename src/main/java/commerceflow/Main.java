package commerceflow;

import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

public final class Main {
    record BatchResult(long added,long elapsedNanos) {}
    static long percentile(List<Long> sorted,double p) {
        return sorted.isEmpty()?0:sorted.get(Math.max(0,(int)Math.ceil(p*sorted.size())-1));
    }
    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("verify")) { verify(); return; }
        if (args.length < 2 || args.length > 4 || !args[0].equals("replay")) throw new IllegalArgumentException("Usage: replay FILE [workers] [row|bulk] | verify");
        int workers=args.length>2 ? Integer.parseInt(args[2]) : 4;
        if (workers<1 || workers>32) throw new IllegalArgumentException("Workers must be 1–32");
        String mode=args.length>3?args[3]:"row";
        if(!mode.equals("row") && !mode.equals("bulk")) throw new IllegalArgumentException("Expected row or bulk");
        boolean bulk=mode.equals("bulk");
        List<Long> latencies=new ArrayList<>();
        long started=System.nanoTime(), seen=0, committed=0;
        try (var executor=Executors.newFixedThreadPool(workers); var reader=Files.newBufferedReader(Path.of(args[1]))) {
            var pending=new ArrayDeque<Future<BatchResult>>();
            while (true) {
                var batch=new ArrayList<Event>(128);
                for (int i=0;i<128;i++) {
                    String line=reader.readLine(); if (line==null) break;
                    batch.add(Event.parse(line));
                }
                if (batch.isEmpty()) break;
                seen+=batch.size();
                long submitted=System.nanoTime();
                pending.add(executor.submit(() -> {
                    long added=Ledger.applyWithRetry(batch,bulk);
                    return new BatchResult(added,System.nanoTime()-submitted);
                }));
                if (pending.size()>=workers*2) {
                    BatchResult result=pending.remove().get();
                    committed+=result.added();latencies.add(result.elapsedNanos());
                }
            }
            while (!pending.isEmpty()) {
                BatchResult result=pending.remove().get();
                committed+=result.added();latencies.add(result.elapsedNanos());
            }
        }
        double seconds=(System.nanoTime()-started)/1e9;
        Collections.sort(latencies);
        System.out.printf(Locale.ROOT,"{\"retry_attempts\":%d,\"input_lines\":%d,\"acknowledged_new_lines\":%d,\"seconds\":%.3f,\"lines_per_second\":%.3f,\"mode\":\"%s\",\"workers\":%d,\"batches\":%d,\"batch_p50_ms\":%.3f,\"batch_p95_ms\":%.3f,\"batch_p99_ms\":%.3f}%n",Ledger.retries.sum(),seen,committed,seconds,seen/seconds,mode,workers,latencies.size(),percentile(latencies,.5)/1e6,percentile(latencies,.95)/1e6,percentile(latencies,.99)/1e6);
    }
    static void verify() throws SQLException {
        String query="""
            WITH raw AS (SELECT occurred_at::date AS ledger_day,count(*) AS line_count,sum(quantity) AS net_units,
              sum(quantity*unit_price) AS net_value,count(*) FILTER (WHERE is_cancellation) AS cancellation_lines FROM retail_event GROUP BY 1),
            differences AS ((SELECT * FROM raw EXCEPT SELECT * FROM daily_ledger) UNION ALL (SELECT * FROM daily_ledger EXCEPT SELECT * FROM raw))
            SELECT (SELECT count(*) FROM differences), (SELECT count(*) FROM retail_event), (SELECT count(*) FROM outbox),
              COALESCE((SELECT sum(net_units) FROM daily_ledger),0), COALESCE((SELECT sum(net_value) FROM daily_ledger),0),
              COALESCE((SELECT sum(cancellation_lines) FROM daily_ledger),0)
            """;
        try (Connection c=Ledger.connect(); Statement s=c.createStatement();ResultSet r=s.executeQuery(query)) {
            r.next(); long mismatch=r.getLong(1), lines=r.getLong(2), events=r.getLong(3);
            System.out.printf("{\"mismatched_days\":%d,\"ledger_lines\":%d,\"outbox_events\":%d,\"net_units\":%s,\"net_line_value_gbp\":\"%s\",\"cancellation_lines\":%s}%n",mismatch,lines,events,r.getString(4),r.getBigDecimal(5).toPlainString(),r.getString(6));
            if(mismatch!=0 || lines!=events) throw new IllegalStateException("Ledger invariant failed");
        }
    }
}
