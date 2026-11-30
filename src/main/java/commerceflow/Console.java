package commerceflow;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.concurrent.*;

public final class Console {
    private static final String SNAPSHOT="""
        WITH raw AS (
          SELECT occurred_at::date AS day,count(*) AS line_count,sum(quantity) AS net_units,
            sum(quantity*unit_price) AS net_value,count(*) FILTER(WHERE is_cancellation) AS cancellation_lines
          FROM retail_event GROUP BY 1
        ), differences AS (
          (SELECT * FROM raw EXCEPT SELECT * FROM daily_ledger)
          UNION ALL (SELECT * FROM daily_ledger EXCEPT SELECT * FROM raw)
        ), projection_diffs AS (
          (SELECT * FROM daily_ledger EXCEPT SELECT * FROM consumer_daily)
          UNION ALL (SELECT * FROM consumer_daily EXCEPT SELECT * FROM daily_ledger)
        )
        SELECT jsonb_build_object(
          'observed_at',clock_timestamp(),
          'ledger_lines',(SELECT count(*) FROM retail_event),
          'net_units',COALESCE((SELECT sum(net_units) FROM daily_ledger),0),
          'net_value_gbp',COALESCE((SELECT sum(net_value) FROM daily_ledger),0)::text,
          'cancellation_lines',COALESCE((SELECT sum(cancellation_lines) FROM daily_ledger),0),
          'outbox_events',(SELECT count(*) FROM outbox),
          'pending_outbox',(SELECT count(*) FROM outbox WHERE delivered_at IS NULL),
          'consumer_receipts',(SELECT count(*) FROM consumer_receipt),
          'ledger_mismatched_days',(SELECT count(*) FROM differences),
          'projection_mismatched_days',(SELECT count(*) FROM projection_diffs),
          'daily',COALESCE((SELECT jsonb_agg(to_jsonb(d) ORDER BY d.day) FROM
             (SELECT day,line_count,net_units,net_value::text AS net_value_gbp,cancellation_lines
              FROM daily_ledger ORDER BY day DESC LIMIT 60) d),'[]'::jsonb))
        """;

    private static final String METRICS="""
        SELECT COALESCE((SELECT sum(line_count) FROM daily_ledger),0),
               (SELECT count(*) FROM outbox WHERE delivered_at IS NULL),
               (SELECT count(*) FROM consumer_receipt),
               COALESCE((SELECT EXTRACT(EPOCH FROM (clock_timestamp()-min(created_at)))
                         FROM outbox WHERE delivered_at IS NULL),0)
        """;
    static void metrics(HttpExchange e) throws IOException {
        String body;
        try(Connection c=Ledger.connect()){
            c.setReadOnly(true);
            try(Statement s=c.createStatement()){
                s.setQueryTimeout(10);
                try(ResultSet r=s.executeQuery(METRICS)){
                    r.next();
                    body="# HELP commerceflow_database_up Database query succeeded.\n"
                        +"# TYPE commerceflow_database_up gauge\ncommerceflow_database_up 1\n"
                        +"# HELP commerceflow_ledger_lines Current committed transaction line count.\n"
                        +"# TYPE commerceflow_ledger_lines gauge\ncommerceflow_ledger_lines "+r.getString(1)+"\n"
                        +"# HELP commerceflow_outbox_pending Current unpublished outbox records.\n"
                        +"# TYPE commerceflow_outbox_pending gauge\ncommerceflow_outbox_pending "+r.getString(2)+"\n"
                        +"# HELP commerceflow_consumer_receipts Current unique downstream receipts.\n"
                        +"# TYPE commerceflow_consumer_receipts gauge\ncommerceflow_consumer_receipts "+r.getString(3)+"\n"
                        +"# HELP commerceflow_outbox_oldest_pending_seconds Age of oldest unpublished outbox record.\n"
                        +"# TYPE commerceflow_outbox_oldest_pending_seconds gauge\ncommerceflow_outbox_oldest_pending_seconds "+r.getBigDecimal(4).toPlainString()+"\n";
                }
            }
        } catch(SQLException ex) {
            text(e,200,"text/plain; version=0.0.4; charset=utf-8",
                "# TYPE commerceflow_database_up gauge\ncommerceflow_database_up 0\n");return;
        }
        text(e,200,"text/plain; version=0.0.4; charset=utf-8",body);
    }
    static void send(HttpExchange e,int status,String type,byte[] bytes) throws IOException {
        e.getResponseHeaders().set("Content-Type",type);
        e.getResponseHeaders().set("Cache-Control","no-store");
        e.getResponseHeaders().set("X-Content-Type-Options","nosniff");
        e.getResponseHeaders().set("Content-Security-Policy","default-src 'self'; frame-ancestors 'none'; base-uri 'none'");
        e.sendResponseHeaders(status,bytes.length);
        try(var out=e.getResponseBody()){out.write(bytes);}
    }
    static void text(HttpExchange e,int status,String type,String body) throws IOException {
        send(e,status,type,body.getBytes(StandardCharsets.UTF_8));
    }
    static void handle(HttpExchange e) throws IOException {
        try {
            if(!e.getRequestMethod().equals("GET")) {
                e.getResponseHeaders().set("Allow","GET");
                text(e,405,"application/json","{\"error\":\"method not allowed\"}");return;
            }
            String path=e.getRequestURI().getPath();
            if(path.equals("/metrics")) {metrics(e);return;}
            if(path.equals("/api/snapshot")) {
                String snapshot;
                try(Connection c=Ledger.connect()) {
                    c.setReadOnly(true);
                    try(Statement s=c.createStatement()){
                        s.setQueryTimeout(10);
                        try(ResultSet r=s.executeQuery(SNAPSHOT)){
                            if(!r.next())throw new SQLException("Missing snapshot");
                            snapshot=r.getString(1);
                        }
                    }
                } catch(SQLException ex) {
                    text(e,503,"application/json","{\"error\":\"database snapshot unavailable\"}");return;
                }
                text(e,200,"application/json",snapshot);return;
            }
            String resource,type;
            switch(path){
                case "/" -> {resource="index.html";type="text/html; charset=utf-8";}
                case "/app.js" -> {resource="app.js";type="text/javascript; charset=utf-8";}
                case "/style.css" -> {resource="style.css";type="text/css; charset=utf-8";}
                default -> {text(e,404,"text/plain","Not found");return;}
            }
            try(var in=Console.class.getResourceAsStream("/console/"+resource)){
                if(in==null){text(e,404,"text/plain","Not found");return;}
                send(e,200,type,in.readAllBytes());
            }
        } finally {e.close();}
    }
    public static void main(String[] args) throws Exception {
        int port=Integer.parseInt(Ledger.env("CONSOLE_PORT","8080"));
        HttpServer server=HttpServer.create(new InetSocketAddress("127.0.0.1",port),32);
        ExecutorService executor=new ThreadPoolExecutor(4,4,0,TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(16),new ThreadPoolExecutor.CallerRunsPolicy());
        server.setExecutor(executor);
        server.createContext("/",Console::handle);
        Runtime.getRuntime().addShutdownHook(new Thread(()->{server.stop(1);executor.shutdownNow();}));
        server.start();
        System.out.println("Local operations console: http://127.0.0.1:"+port);
    }
}
