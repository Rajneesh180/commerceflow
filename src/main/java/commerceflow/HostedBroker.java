package commerceflow;

import java.sql.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

/** Drain the shared topic on demand, routing financial effects to each session's schema. */
final class HostedBroker {
    private static final ScheduledExecutorService executor=Executors.newSingleThreadScheduledExecutor();
    private static boolean scheduled,dirty;
    static synchronized void start(){
        if(!HostedReplay.KAFKA_ENABLED)return;
        dirty=true;
        if(!scheduled){scheduled=true;executor.schedule(HostedBroker::drain,1,TimeUnit.SECONDS);}
    }
    private static void drain(){
        synchronized(HostedBroker.class){dirty=false;}
        int delay=1;
        try(var c=HostedReplay.connect()){
            List<String> names=new ArrayList<>();
            try(var s=c.createStatement();var r=s.executeQuery("SELECT name FROM "+HostedReplay.REGISTRY)){
                while(r.next())names.add(r.getString(1));
            }
            if(!names.isEmpty()){
                var config=Broker.common();config.put("acks","all");config.put("enable.idempotence","true");
                try(var producer=new KafkaProducer<>(config,new StringSerializer(),new StringSerializer())){
                    for(String name:names) {
                        if(publish(c,producer,name)) synchronized(HostedBroker.class){dirty=true;}
                    }
                }
                consume(c);
            }
        }catch(Exception e){
            System.err.println("Broker drain deferred: "+e.getClass().getSimpleName());
            delay=30;synchronized(HostedBroker.class){dirty=true;}
        }finally{
            synchronized(HostedBroker.class){
                if(dirty)executor.schedule(HostedBroker::drain,delay,TimeUnit.SECONDS);else scheduled=false;
            }
        }
    }
    private static boolean publish(Connection c,KafkaProducer<String,String> producer,String name)throws Exception {
        if(!name.matches("cf_[0-9a-f]{32}"))throw new SQLException("Invalid namespace");
        c.setSchema(name);c.setAutoCommit(false);
        for(int chunk=0;chunk<4;chunk++){
            List<Broker.Envelope> batch=new ArrayList<>();
            try(var s=c.prepareStatement(Broker.FETCH);var r=s.executeQuery()){
                while(r.next())batch.add(new Broker.Envelope(r.getString(1),r.getString(2)));
            }
            if(batch.isEmpty()){c.commit();return false;}
            var acknowledgements=new ArrayList<Future<RecordMetadata>>();
            for(var e:batch)acknowledgements.add(producer.send(new ProducerRecord<>(HostedReplay.TOPIC,name+"/"+e.id(),e.payload())));
            for(var ack:acknowledgements)ack.get();
            try(var mark=c.prepareStatement("UPDATE outbox SET delivered_at=clock_timestamp() WHERE event_id=ANY(?)")){
                var ids=c.createArrayOf("text",batch.stream().map(Broker.Envelope::id).toArray(String[]::new));
                try {mark.setArray(1,ids);mark.executeUpdate();} finally {ids.free();}
            }
            c.commit();
            if(batch.size()<100)return false;
        }
        return true;
    }
    private static void consume(Connection c)throws Exception{
        var config=Broker.common();config.put("group.id","commerceflow-hosted-projection-v1");
        config.put("enable.auto.commit","false");config.put("auto.offset.reset","earliest");config.put("max.poll.records","100");
        try(var consumer=new KafkaConsumer<>(config,new StringDeserializer(),new StringDeserializer())){
            var parts=consumer.partitionsFor(HostedReplay.TOPIC,Duration.ofSeconds(20)).stream()
                .map(p->new TopicPartition(p.topic(),p.partition())).toList();
            if(parts.isEmpty())throw new IllegalStateException("Missing replay topic");
            var end=consumer.endOffsets(parts);
            consumer.subscribe(List.of(HostedReplay.TOPIC));
            long deadline=System.nanoTime()+TimeUnit.MINUTES.toNanos(2);
            while(System.nanoTime()<deadline){
                var records=consumer.poll(Duration.ofMillis(500));
                Map<String,List<Broker.Envelope>> grouped=new LinkedHashMap<>();
                for(var r:records){
                    if(r.key()==null)throw new SQLException("Missing envelope key");
                    String[] key=r.key().split("/",-1);
                    if(key.length!=2||!key[0].matches("cf_[0-9a-f]{32}")||!key[1].matches("[0-9a-f]{64}"))throw new SQLException("Invalid envelope");
                    grouped.computeIfAbsent(key[0],k->new ArrayList<>()).add(new Broker.Envelope(key[1],r.value()));
                }
                for(var group:grouped.entrySet()){
                    if(!HostedReplay.exists(c,group.getKey()))continue;
                    c.setSchema(group.getKey());
                    projectBatch(c,group.getValue());
                }
                c.commit();
                if(!records.isEmpty())consumer.commitSync();
                if(consumer.assignment().containsAll(parts)&&parts.stream().allMatch(p->consumer.position(p)>=end.get(p)))return;
            }
            throw new IllegalStateException("Timed out draining topic");
        }
    }
    // Validate all broker payloads before applying any financial projection.
    // Only new receipts contribute to the set-based daily aggregate.
    private static void projectBatch(Connection c,List<Broker.Envelope> rows)throws SQLException {
        var ids=c.createArrayOf("text",rows.stream().map(Broker.Envelope::id).toArray(String[]::new));
        try {
            var payloads=c.createArrayOf("text",rows.stream().map(Broker.Envelope::payload).toArray(String[]::new));
            try {
                try(var validate=c.prepareStatement("""
                    SELECT count(*) FROM unnest(?::text[],?::text[]) AS b(id,payload)
                    LEFT JOIN retail_event e ON e.event_id=b.id
                    LEFT JOIN consumer_receipt r ON r.event_id=b.id
                    WHERE e.event_id IS NULL OR b.payload IS NULL OR to_jsonb(e) IS DISTINCT FROM b.payload::jsonb
                       OR (r.event_id IS NOT NULL AND r.payload IS DISTINCT FROM b.payload::jsonb)
                    """)){
                    validate.setArray(1,ids);validate.setArray(2,payloads);
                    try(var result=validate.executeQuery()){result.next();if(result.getLong(1)!=0)throw new SQLException("Envelope conflicts with ledger or receipt");}
                }
                try(var project=c.prepareStatement("""
                    WITH received AS (
                      INSERT INTO consumer_receipt(event_id,payload)
                      SELECT DISTINCT b.id,b.payload::jsonb FROM unnest(?::text[],?::text[]) AS b(id,payload)
                      ON CONFLICT(event_id) DO NOTHING RETURNING payload
                    ), daily AS (
                      SELECT (payload->>'occurred_at')::timestamp::date AS day, count(*) AS lines,
                        sum((payload->>'quantity')::bigint) AS units,
                        sum((payload->>'quantity')::numeric*(payload->>'unit_price')::numeric) AS value,
                        count(*) FILTER (WHERE (payload->>'is_cancellation')::boolean) AS cancellations
                      FROM received GROUP BY 1
                    )
                    INSERT INTO consumer_daily(day,line_count,net_units,net_value,cancellation_lines)
                    SELECT day,lines,units,value,cancellations FROM daily
                    ON CONFLICT(day) DO UPDATE SET line_count=consumer_daily.line_count+EXCLUDED.line_count,
                      net_units=consumer_daily.net_units+EXCLUDED.net_units,
                      net_value=consumer_daily.net_value+EXCLUDED.net_value,
                      cancellation_lines=consumer_daily.cancellation_lines+EXCLUDED.cancellation_lines
                    """)){
                    project.setArray(1,ids);project.setArray(2,payloads);project.executeUpdate();
                }
            } finally {payloads.free();}
        } finally {ids.free();}
    }

}
