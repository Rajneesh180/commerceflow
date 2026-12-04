package commerceflow;

import com.sun.net.httpserver.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.StatusCode;

/** Bounded historical replay service. Each anonymous session owns a private PostgreSQL schema. */
public final class HostedReplay {
    static final String REGISTRY="public.commerceflow_sessions";
    static final boolean KAFKA_ENABLED=Boolean.parseBoolean(Ledger.env("KAFKA_ENABLED","true"));
    static final String TOPIC=Ledger.env("KAFKA_TOPIC","commerceflow-replay");
    static com.zaxxer.hikari.HikariDataSource pool;
    static Connection connect() throws SQLException{return pool.getConnection();}
    static List<Event> source;
    static String ddl;
    static final String EMPTY="{\"entries\":[],\"net\":\"0\",\"receipts\":0,\"pending\":0,\"retries\":0}";
    static String schema(String token) throws Exception {
        if(token==null||!token.matches("Bearer [0-9a-f-]{36}")) throw new IllegalArgumentException();
        byte[] hash=MessageDigest.getInstance("SHA-256").digest(token.getBytes(StandardCharsets.US_ASCII));
        return "cf_"+HexFormat.of().formatHex(hash,0,16);
    }
    static boolean exists(Connection c,String name) throws SQLException {
        try(var s=c.prepareStatement("SELECT 1 FROM "+REGISTRY+" WHERE name=?")){
            s.setString(1,name);
            try(var r=s.executeQuery()){return r.next();}
        }
    }
    static void prepare(Connection c,String name) throws SQLException {
        c.setAutoCommit(false);
        try(var s=c.createStatement()){
            s.execute("SELECT pg_advisory_xact_lock(722104385)");
            if(!exists(c,name)){
                try(var old=s.executeQuery("SELECT name FROM "+REGISTRY+" WHERE touched<now()-interval '24 hours'")){
                    var expired=new ArrayList<String>();while(old.next())expired.add(old.getString(1));
                    for(String id:expired)drop(c,id);
                }
                try(var count=s.executeQuery("SELECT count(*) FROM "+REGISTRY)){
                    count.next();if(count.getInt(1)>=12)throw new SQLException("Session capacity reached","53300");
                }
                s.execute("CREATE SCHEMA "+name);
                c.setSchema(name);s.execute(ddl);
                s.execute("CREATE TABLE delivery_attempt(event_id text PRIMARY KEY, attempts integer NOT NULL)");
                s.execute("CREATE TABLE run_info(retries bigint NOT NULL)");
                s.execute("INSERT INTO run_info VALUES (0)");
                try(var add=c.prepareStatement("INSERT INTO "+REGISTRY+"(name) VALUES(?)")){add.setString(1,name);add.executeUpdate();}
            }
            try(var touch=c.prepareStatement("UPDATE "+REGISTRY+" SET touched=now() WHERE name=?")){touch.setString(1,name);touch.executeUpdate();}
            c.commit();
        }catch(SQLException ex){c.rollback();throw ex;}
        c.setSchema(name);
    }
    static void drop(Connection c,String name) throws SQLException {
        if(!name.matches("cf_[0-9a-f]{32}"))throw new SQLException("Invalid namespace");
        try(var s=c.createStatement()){s.execute("DROP SCHEMA IF EXISTS "+name+" CASCADE");}
        try(var s=c.prepareStatement("DELETE FROM "+REGISTRY+" WHERE name=?")){s.setString(1,name);s.executeUpdate();}
    }
    static String snapshot(Connection c,String name) throws SQLException {
        if(!exists(c,name))return EMPTY;
        c.setSchema(name);
        try(var s=c.createStatement();var r=s.executeQuery("""
            SELECT json_build_object(
            'mismatches',(SELECT count(*) FROM (
                SELECT day,line_count,net_units,net_value,cancellation_lines FROM daily_ledger
                EXCEPT SELECT occurred_at::date,count(*),sum(quantity),sum(quantity*unit_price),
                    count(*) FILTER (WHERE is_cancellation) FROM retail_event GROUP BY 1
                ) differences) + (SELECT count(DISTINCT occurred_at::date) FROM retail_event WHERE
                    occurred_at::date NOT IN (SELECT day FROM daily_ledger)),
            'projectionMismatches',(SELECT count(*) FROM (
                (SELECT * FROM daily_ledger EXCEPT SELECT * FROM consumer_daily)
                UNION ALL (SELECT * FROM consumer_daily EXCEPT SELECT * FROM daily_ledger)
                ) projection_differences),
            'payloadMismatches',(SELECT count(*) FROM retail_event e FULL JOIN consumer_receipt r USING(event_id)
                WHERE e.event_id IS NULL OR r.event_id IS NULL OR to_jsonb(e) IS DISTINCT FROM r.payload),
            'entries',COALESCE((SELECT json_agg(json_build_array(e.event_id,coalesce(a.attempts,1))) FROM retail_event e LEFT JOIN delivery_attempt a USING(event_id)),'[]'),
            'net',coalesce((SELECT sum(net_value) FROM daily_ledger),0)::text,
            'pending',(SELECT count(*) FROM outbox WHERE delivered_at IS NULL),
            'receipts',(SELECT count(*) FROM consumer_receipt),
            'retries',(SELECT retries FROM run_info))
            """)){r.next();return r.getString(1);}
    }
    static long apply(Event[] batch,boolean bulk,String fault,String name) throws Exception {
        var span=GlobalOpenTelemetry.getTracer("commerceflow").spanBuilder("hosted.apply_batch")
            .setAttribute("commerceflow.mode",bulk?"bulk":"row").setAttribute("commerceflow.batch.size",(long)batch.length).startSpan();
        try(var scope=span.makeCurrent();var c=connect()){
            prepare(c,name);
            var rows=Arrays.asList(batch);
            int retries=0;
            if(fault.equals("rollback")){
                // A conflicting payload follows a genuine row; both engines must reject the batch.
                var e=batch[0];
                var conflict=new Event(e.id(),"0".repeat(64),e.invoice(),e.sku(),e.time(),e.quantity(),e.price());
                try {write(c,List.of(e,conflict),bulk);throw new IllegalStateException("Conflict accepted");}
                catch(SQLException ex){if(!"23505".equals(ex.getSQLState()))throw ex;retries++;}
            }
            long added=write(c,rows,bulk);
            if(fault.equals("ack")||fault.equals("duplicate")){
                if(write(c,rows,bulk)!=0)throw new SQLException("Duplicate added financial effects");
                if(fault.equals("ack"))retries++;
            }
            try(var record=c.prepareStatement("INSERT INTO delivery_attempt VALUES (?,?) ON CONFLICT(event_id) DO UPDATE SET attempts=delivery_attempt.attempts+EXCLUDED.attempts")){
                for(Event e:batch){record.setString(1,e.id());record.setInt(2,fault.equals("ack")||fault.equals("duplicate")?2:1);record.addBatch();}record.executeBatch();
            }
            try(var s=c.prepareStatement("UPDATE run_info SET retries=retries+?")){s.setInt(1,retries);s.executeUpdate();}
            c.commit();HostedBroker.start();span.setAttribute("commerceflow.new_rows",added);return retries;
        }catch(Exception e){span.setStatus(StatusCode.ERROR);throw e;}finally{span.end();}
    }
    static long write(Connection c,List<Event> rows,boolean bulk)throws SQLException{
        return bulk?Ledger.applyBulk(c,rows):Ledger.apply(c,rows);
    }
    static void reply(HttpExchange e,int code,String json)throws java.io.IOException{Console.text(e,code,"application/json",json);}
    static void handle(HttpExchange e)throws java.io.IOException{
        try{
            String path=e.getRequestURI().getPath(),method=e.getRequestMethod();
            if(path.equals("/health")&&method.equals("GET")){reply(e,200,"{\"runtime\":\"java-postgres-kafka\",\"brokerConfigured\":"+KAFKA_ENABLED+"}");return;}
            String name=schema(e.getRequestHeaders().getFirst("Authorization"));
            if(path.equals("/session")&&method.equals("GET")){
                try(var c=connect()){reply(e,200,snapshot(c,name));}return;
            }
            if(path.equals("/reset")&&method.equals("POST")){
                try(var c=connect();var s=c.createStatement()){
                    c.setAutoCommit(false);s.execute("SELECT pg_advisory_xact_lock(722104385)");
                    if(exists(c,name))drop(c,name);
                    c.commit();
                }
                reply(e,200,"{}");return;
            }
            if(path.equals("/batch")&&method.equals("POST")){
                String q=Objects.toString(e.getRequestURI().getRawQuery(),"");
                var match=java.util.regex.Pattern.compile("offset=(\\d{1,4})&count=(\\d{1,2})&mode=(row|bulk)&fault=(none|rollback|ack|duplicate)").matcher(q);
                if(!match.matches())throw new IllegalArgumentException();
                int start=Integer.parseInt(match.group(1)),count=Integer.parseInt(match.group(2));
                if(count<1||count>32||start+count>source.size())throw new IllegalArgumentException();
                long tick=System.nanoTime();
                long retries=apply(source.subList(start,start+count).toArray(Event[]::new),match.group(3).equals("bulk"),match.group(4),name);
                reply(e,200,"{\"ms\":"+((System.nanoTime()-tick)/1e6)+",\"retries\":"+retries+"}");return;
            }
            if(path.equals("/metrics")&&method.equals("GET")){
                try(var c=connect()){
                    if(!exists(c,name)){Console.text(e,200,"text/plain","commerceflow_session_active 0\n");return;}
                    c.setSchema(name);
                    try(var s=c.createStatement();var rs=s.executeQuery("SELECT (SELECT count(*) FROM retail_event),(SELECT count(*) FROM outbox WHERE delivered_at IS NULL),(SELECT count(*) FROM consumer_receipt),(SELECT retries FROM run_info)")){
                        rs.next();Console.text(e,200,"text/plain; version=0.0.4","commerceflow_database_up 1\ncommerceflow_ledger_lines "+rs.getLong(1)+"\ncommerceflow_outbox_pending "+rs.getLong(2)+"\ncommerceflow_consumer_receipts "+rs.getLong(3)+"\ncommerceflow_session_retries "+rs.getLong(4)+"\n");
                    }
                }return;
            }
            reply(e,404,"{\"error\":\"unknown endpoint\"}");
        }catch(IllegalArgumentException ex){reply(e,400,"{\"error\":\"invalid session or request\"}");}
        catch(Exception ex){System.err.println("Replay request failed: "+ex.getClass().getSimpleName());reply(e,503,"{\"error\":\"backend unavailable or session capacity reached\"}");}
        finally{e.close();}
    }
    public static void main(String[] args)throws Exception{
        var config=new com.zaxxer.hikari.HikariConfig();
        config.setJdbcUrl(Ledger.env("JDBC_URL","jdbc:postgresql://localhost:5432/commerceflow"));
        config.setUsername(Ledger.env("DB_USER","commerceflow"));config.setPassword(Ledger.env("DB_PASSWORD",""));
        config.setSchema("public");config.setMinimumIdle(0);config.setMaximumPoolSize(6);config.setIdleTimeout(30000);
        pool=new com.zaxxer.hikari.HikariDataSource(config);
        io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk.builder()
            .addPropertiesSupplier(()->Map.of("otel.service.name","commerceflow-replay","otel.traces.exporter","logging",
                "otel.metrics.exporter","none","otel.logs.exporter","none"))
            .setResultAsGlobal().build();
        Path sample=Path.of("service/sample.tsv");
        if(!HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(sample))).equals("82ce7a3bfa7b73d3610a50e5e2492988a24cc8c813f396895c5fcc5aa765d8fa"))throw new IllegalArgumentException("Historical sample checksum mismatch");
        source=Files.readAllLines(sample).stream().map(Event::parse).toList();
        ddl=Files.readString(Path.of("db/schema.sql"));
        try(var c=connect();var s=c.createStatement()){s.execute("CREATE TABLE IF NOT EXISTS "+REGISTRY+"(name text PRIMARY KEY,touched timestamptz NOT NULL DEFAULT now())");}
        if(Boolean.parseBoolean(System.getenv("KAFKA_BUNDLED"))){
            try(var c=connect();var s=c.createStatement()){
                List<String> retained=new ArrayList<>();
                try(var rs=s.executeQuery("SELECT name FROM "+REGISTRY)){
                    while(rs.next())retained.add(rs.getString(1));
                }
                for(String name:retained){
                    if(!name.matches("cf_[0-9a-f]{32}"))throw new SQLException("Invalid namespace");
                    c.setSchema(name);s.executeUpdate("UPDATE outbox SET delivered_at=NULL WHERE delivered_at IS NOT NULL");
                }
            }
        }
        HostedBroker.start();
        var server=HttpServer.create(new InetSocketAddress(Integer.parseInt(Ledger.env("PORT","8080"))),32);
        server.createContext("/",HostedReplay::handle);
        server.setExecutor(new ThreadPoolExecutor(4,4,0,TimeUnit.SECONDS,new ArrayBlockingQueue<>(32),new ThreadPoolExecutor.CallerRunsPolicy()));
        server.start();
    }
}
