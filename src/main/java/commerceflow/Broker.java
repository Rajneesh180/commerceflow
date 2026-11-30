package commerceflow;

import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class Broker {
    private static final String TOPIC = "retail-lines-v1";
    private static final String GROUP = "commerceflow-projection-v1";
    private static final String FETCH = """
        SELECT o.event_id, to_jsonb(e)::text
        FROM outbox o JOIN retail_event e USING(event_id)
        WHERE o.delivered_at IS NULL ORDER BY o.event_id LIMIT 100
        FOR UPDATE OF o SKIP LOCKED
        """;
    private static final String PROJECT = """
        WITH received AS (
          INSERT INTO consumer_receipt(event_id,payload) VALUES (?,?::jsonb)
          ON CONFLICT(event_id) DO NOTHING RETURNING payload
        )
        INSERT INTO consumer_daily(day,line_count,net_units,net_value,cancellation_lines)
        SELECT (payload->>'occurred_at')::timestamp::date,1,(payload->>'quantity')::bigint,
          (payload->>'quantity')::numeric*(payload->>'unit_price')::numeric,
          CASE WHEN (payload->>'is_cancellation')::boolean THEN 1 ELSE 0 END FROM received
        ON CONFLICT(day) DO UPDATE SET line_count=consumer_daily.line_count+1,
          net_units=consumer_daily.net_units+EXCLUDED.net_units,
          net_value=consumer_daily.net_value+EXCLUDED.net_value,
          cancellation_lines=consumer_daily.cancellation_lines+EXCLUDED.cancellation_lines
        """;

    static Properties common() {
        Properties p = new Properties();
        p.put("bootstrap.servers", Ledger.env("KAFKA_BOOTSTRAP","localhost:9092"));
        p.put("request.timeout.ms","15000");
        p.put("default.api.timeout.ms","30000");
        return p;
    }
    static void topic() throws Exception {
        try (Admin admin=Admin.create(common())) {
            try { admin.createTopics(List.of(new NewTopic(TOPIC,4,(short)1))).all().get(); }
            catch (java.util.concurrent.ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) throw e;
            }
        }
    }
    public static void main(String[] args) throws Exception {
        if (args.length<1 || args.length>2 || (args.length==2 && !args[1].equals("--crash-after-commit"))) throw new IllegalArgumentException("publish|consume|verify [--crash-after-commit]");
        boolean crash=args.length==2;
        switch(args[0]) {
            case "publish" -> { topic(); publish(crash); }
            case "consume" -> consume(crash);
            case "verify" -> { if(crash) throw new IllegalArgumentException("verify does not support fault injection"); verify(); }
            default -> throw new IllegalArgumentException("unknown command");
        }
    }
    record Envelope(String id,String payload) {}
    static void publish(boolean crash) throws Exception {
        Properties p=common();
        p.put("key.serializer",StringSerializer.class.getName());
        p.put("value.serializer",StringSerializer.class.getName());
        p.put("acks","all");
        p.put("enable.idempotence","true");
        p.put("delivery.timeout.ms","60000");
        long sent=0;
        try (KafkaProducer<String,String> producer=new KafkaProducer<>(p); Connection c=Ledger.connect()) {
            c.setAutoCommit(false);
            while (true) {
                List<Envelope> batch=new ArrayList<>();
                try (PreparedStatement query=c.prepareStatement(FETCH); ResultSet r=query.executeQuery()) {
                    while(r.next()) batch.add(new Envelope(r.getString(1),r.getString(2)));
                }
                if(batch.isEmpty()) {c.commit(); break;}
                List<Future<RecordMetadata>> acknowledgements=new ArrayList<>();
                for(Envelope e:batch) acknowledgements.add(producer.send(new ProducerRecord<>(TOPIC,e.id(),e.payload())));
                for(Future<RecordMetadata> ack:acknowledgements) ack.get();
                if(crash) {
                    System.out.println("Injected publisher exit after broker acknowledgement, before database acknowledgement");
                    System.out.flush();
                    Runtime.getRuntime().halt(75);
                }
                try(PreparedStatement update=c.prepareStatement("UPDATE outbox SET delivered_at=clock_timestamp() WHERE event_id=?")) {
                    for(Envelope e:batch) {update.setString(1,e.id());update.addBatch();}
                    update.executeBatch();
                }
                c.commit(); sent+=batch.size();
            }
        }
        System.out.printf("{\"published\":%d}%n",sent);
    }
    static void consume(boolean crash) throws Exception {
        Properties p=common();
        p.put("key.deserializer",StringDeserializer.class.getName());
        p.put("value.deserializer",StringDeserializer.class.getName());
        p.put("group.id",GROUP);
        p.put("enable.auto.commit","false");
        p.put("auto.offset.reset","earliest");
        p.put("max.poll.records","100");
        long inserted=0,duplicates=0;
        try(KafkaConsumer<String,String> consumer=new KafkaConsumer<>(p);Connection c=Ledger.connect()) {
            c.setAutoCommit(false);
            consumer.subscribe(List.of(TOPIC));
            int idle=0;
            try(PreparedStatement apply=c.prepareStatement(PROJECT);
                PreparedStatement matches=c.prepareStatement("SELECT payload=?::jsonb FROM consumer_receipt WHERE event_id=?")) {
                while(idle<10) {
                    ConsumerRecords<String,String> records=consumer.poll(Duration.ofSeconds(1));
                    if(records.isEmpty()) {idle++;continue;}
                    idle=0;
                    for(ConsumerRecord<String,String> record:records) {
                        apply.setString(1,record.key());apply.setString(2,record.value());
                        if(apply.executeUpdate()==1) inserted++;
                        else {
                            matches.setString(1,record.value()); matches.setString(2,record.key());
                            try(ResultSet r=matches.executeQuery()) {
                                if(!r.next() || !r.getBoolean(1)) throw new SQLException("Conflicting broker event payload");
                            }
                            duplicates++;
                        }
                    }
                    c.commit();
                    if(crash) {
                        System.out.println("Injected consumer exit after projection commit, before offset commit");
                        System.out.flush();
                        Runtime.getRuntime().halt(76);
                    }
                    consumer.commitSync();
                }
            }
        }
        System.out.printf("{\"new_receipts\":%d,\"duplicate_deliveries\":%d}%n",inserted,duplicates);
    }
    static void verify() throws SQLException {
        String sql="""
            WITH diffs AS ((SELECT * FROM daily_ledger EXCEPT SELECT * FROM consumer_daily)
                           UNION ALL (SELECT * FROM consumer_daily EXCEPT SELECT * FROM daily_ledger))
            SELECT (SELECT count(*) FROM outbox WHERE delivered_at IS NULL),
              (SELECT count(*) FROM retail_event), (SELECT count(*) FROM consumer_receipt),
              (SELECT count(*) FROM diffs),
              (SELECT count(*) FROM retail_event e FULL JOIN consumer_receipt r USING(event_id)
                WHERE e.event_id IS NULL OR r.event_id IS NULL OR to_jsonb(e) IS DISTINCT FROM r.payload)
            """;
        try(Connection c=Ledger.connect();Statement s=c.createStatement();ResultSet r=s.executeQuery(sql)) {
            r.next();
            long pending=r.getLong(1),source=r.getLong(2),receipts=r.getLong(3),days=r.getLong(4),payloads=r.getLong(5);
            System.out.printf("{\"pending_outbox\":%d,\"source_events\":%d,\"consumer_receipts\":%d,\"mismatched_days\":%d,\"mismatched_payloads\":%d}%n",pending,source,receipts,days,payloads);
            if(source==0 || pending!=0 || source!=receipts || days!=0 || payloads!=0) throw new IllegalStateException("Broker projection mismatch");
        }
    }
}
