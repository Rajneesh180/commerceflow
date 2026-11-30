package commerceflow;

import java.sql.*;
import java.util.*;
import java.util.concurrent.atomic.LongAdder;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.StatusCode;

final class Ledger {
    static final LongAdder retries = new LongAdder();
    private static final String APPLY = """
        WITH inserted AS (
          INSERT INTO retail_event(event_id,payload_hash,invoice,sku,occurred_at,quantity,unit_price,is_cancellation)
          VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING RETURNING *
        ), aggregate AS (
          INSERT INTO daily_ledger(day,line_count,net_units,net_value,cancellation_lines)
          SELECT occurred_at::date,1,quantity,quantity*unit_price,CASE WHEN is_cancellation THEN 1 ELSE 0 END FROM inserted
          ON CONFLICT(day) DO UPDATE SET line_count=daily_ledger.line_count+1,
             net_units=daily_ledger.net_units+EXCLUDED.net_units,
             net_value=daily_ledger.net_value+EXCLUDED.net_value,
             cancellation_lines=daily_ledger.cancellation_lines+EXCLUDED.cancellation_lines
          RETURNING day
        ) INSERT INTO outbox(event_id) SELECT event_id FROM inserted
        """;
    static Connection connect() throws SQLException {
        return DriverManager.getConnection(env("JDBC_URL", "jdbc:postgresql://localhost:5432/commerceflow"),
            env("DB_USER", "commerceflow"), env("DB_PASSWORD", ""));
    }
    static String env(String key, String fallback) { return System.getenv().getOrDefault(key, fallback); }
    static long apply(Connection connection, List<Event> events) throws SQLException {
        connection.setAutoCommit(false);
        try (PreparedStatement insert = connection.prepareStatement(APPLY);
             PreparedStatement existing = connection.prepareStatement("SELECT payload_hash FROM retail_event WHERE event_id=?")) {
            long added = 0;
            for (Event e : events) {
                insert.setString(1,e.id()); insert.setString(2,e.hash()); insert.setString(3,e.invoice()); insert.setString(4,e.sku());
                insert.setObject(5,e.time()); insert.setLong(6,e.quantity()); insert.setBigDecimal(7,e.price()); insert.setBoolean(8,e.cancellation());
                if (insert.executeUpdate() == 1) added++;
                else {
                    existing.setString(1,e.id());
                    try (ResultSet r = existing.executeQuery()) {
                        if (!r.next() || !r.getString(1).equals(e.hash())) throw new SQLException("Conflicting payload for event ID", "23505");
                    }
                }
            }
            connection.commit(); return added;
        } catch (SQLException | RuntimeException ex) {
            try { connection.rollback(); } catch (SQLException rollback) { ex.addSuppressed(rollback); }
            throw ex;
        }
    }
    static long applyBulk(Connection connection, List<Event> events) throws SQLException {
        if(events.isEmpty()) return 0;
        Map<String,Event> unique = new TreeMap<>();
        for(Event event:events) {
            Event previous=unique.putIfAbsent(event.id(),event);
            if(previous!=null && !previous.hash().equals(event.hash()))
                throw new SQLException("Conflicting payload within batch","23505");
        }
        String placeholders=String.join(",",Collections.nCopies(unique.size(),"(?, ?, ?, ?, ?::timestamp, ?::bigint, ?::numeric, ?::boolean)"));
        String sql="""
            WITH incoming(event_id,payload_hash,invoice,sku,occurred_at,quantity,unit_price,is_cancellation) AS (VALUES %s),
            inserted AS (
                INSERT INTO retail_event(event_id,payload_hash,invoice,sku,occurred_at,quantity,unit_price,is_cancellation)
                SELECT * FROM incoming ORDER BY event_id
                ON CONFLICT(event_id) DO NOTHING RETURNING *
            ), aggregate AS (
                INSERT INTO daily_ledger(day,line_count,net_units,net_value,cancellation_lines)
                SELECT occurred_at::date,count(*),sum(quantity),sum(quantity*unit_price),
                    count(*) FILTER (WHERE is_cancellation)
                FROM inserted GROUP BY occurred_at::date ORDER BY occurred_at::date
                ON CONFLICT(day) DO UPDATE SET line_count=daily_ledger.line_count+EXCLUDED.line_count,
                    net_units=daily_ledger.net_units+EXCLUDED.net_units,
                    net_value=daily_ledger.net_value+EXCLUDED.net_value,
                    cancellation_lines=daily_ledger.cancellation_lines+EXCLUDED.cancellation_lines
                RETURNING day
            ) INSERT INTO outbox(event_id) SELECT event_id FROM inserted
            """.formatted(placeholders);
        connection.setAutoCommit(false);
        try(PreparedStatement insert=connection.prepareStatement(sql);
            PreparedStatement check=connection.prepareStatement("SELECT event_id,payload_hash FROM retail_event WHERE event_id=ANY(?)")) {
            int i=1;
            for(Event e:unique.values()) {
                insert.setString(i++,e.id());insert.setString(i++,e.hash());insert.setString(i++,e.invoice());
                insert.setString(i++,e.sku());insert.setObject(i++,e.time());insert.setLong(i++,e.quantity());
                insert.setBigDecimal(i++,e.price());insert.setBoolean(i++,e.cancellation());
            }
            long added=insert.executeUpdate();
            // A new READ COMMITTED statement sees rows committed by competing insertions.
            // Any conflicting existing payload rolls back the whole batch, including aggregates.
            Array ids=connection.createArrayOf("text",unique.keySet().toArray(String[]::new));
            try {
                check.setArray(1,ids);
                int matched=0;
                try(ResultSet r=check.executeQuery()) {
                    while(r.next()) {
                        Event expected=unique.get(r.getString(1));
                        if(expected==null || !expected.hash().equals(r.getString(2)))
                            throw new SQLException("Conflicting payload for event ID","23505");
                        matched++;
                    }
                }
                if(matched!=unique.size()) throw new SQLException("Missing batch event");
            } finally {ids.free();}
            connection.commit();return added;
        } catch(SQLException | RuntimeException ex) {
            try {connection.rollback();} catch(SQLException rollback) {ex.addSuppressed(rollback);}
            throw ex;
        }
    }
    static long applyWithRetry(List<Event> events, boolean bulk) throws Exception {
        var span=GlobalOpenTelemetry.getTracer("commerceflow").spanBuilder("ledger.apply_batch")
            .setAttribute("commerceflow.mode",bulk?"bulk":"row")
            .setAttribute("commerceflow.batch.size",(long)events.size()).startSpan();
        try(var scope=span.makeCurrent()) {
            for(int attempt=0;;attempt++) {
                try(Connection connection=connect()) {
                    long added=bulk?applyBulk(connection,events):apply(connection,events);
                    span.setAttribute("commerceflow.new_rows",added);
                    span.setAttribute("commerceflow.retries",(long)attempt);
                    return added;
                } catch(SQLException e) {
                    String state=e.getSQLState();
                    if(attempt>=4 || state==null || !(state.startsWith("40") || state.startsWith("08"))) throw e;
                    retries.increment();
                    span.addEvent("database.retry");
                    Thread.sleep((50L << attempt)+java.util.concurrent.ThreadLocalRandom.current().nextLong(50));
                }
            }
        } catch(Exception e) {
            span.setStatus(StatusCode.ERROR);
            span.setAttribute("error.type",e.getClass().getSimpleName());
            throw e;
        } finally {span.end();}
    }
}
