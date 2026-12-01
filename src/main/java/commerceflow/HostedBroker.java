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
                    for(String name:names)publish(c,producer,name);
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
    private static void publish(Connection c,KafkaProducer<String,String> producer,String name)throws Exception {
        if(!name.matches("cf_[0-9a-f]{32}"))throw new SQLException("Invalid namespace");
        c.setSchema(name);c.setAutoCommit(false);
        while(true){
            List<Broker.Envelope> batch=new ArrayList<>();
            try(var s=c.prepareStatement(Broker.FETCH);var r=s.executeQuery()){
                while(r.next())batch.add(new Broker.Envelope(r.getString(1),r.getString(2)));
            }
            if(batch.isEmpty()){c.commit();return;}
            var acknowledgements=new ArrayList<Future<RecordMetadata>>();
            for(var e:batch)acknowledgements.add(producer.send(new ProducerRecord<>(HostedReplay.TOPIC,name+"/"+e.id(),e.payload())));
            for(var ack:acknowledgements)ack.get();
            try(var mark=c.prepareStatement("UPDATE outbox SET delivered_at=clock_timestamp() WHERE event_id=?")){
                for(var e:batch){mark.setString(1,e.id());mark.addBatch();}mark.executeBatch();
            }
            c.commit();
        }
    }
    private static void consume(Connection c)throws Exception{
        var config=Broker.common();config.put("group.id","commerceflow-hosted-projection-v1");
        config.put("enable.auto.commit","false");config.put("auto.offset.reset","earliest");
        try(var consumer=new KafkaConsumer<>(config,new StringDeserializer(),new StringDeserializer())){
            var parts=consumer.partitionsFor(HostedReplay.TOPIC,Duration.ofSeconds(20)).stream()
                .map(p->new TopicPartition(p.topic(),p.partition())).toList();
            if(parts.isEmpty())throw new IllegalStateException("Missing replay topic");
            var end=consumer.endOffsets(parts);
            consumer.subscribe(List.of(HostedReplay.TOPIC));
            long deadline=System.nanoTime()+TimeUnit.MINUTES.toNanos(2);
            while(System.nanoTime()<deadline){
                var records=consumer.poll(Duration.ofMillis(500));
                for(var r:records){
                    String[] key=r.key().split("/",-1);
                    if(key.length!=2||!key[0].matches("cf_[0-9a-f]{32}")||!key[1].matches("[0-9a-f]{64}"))throw new SQLException("Invalid envelope");
                    if(!HostedReplay.exists(c,key[0]))continue; // expired session
                    c.setSchema(key[0]);
                    try(var source=c.prepareStatement("SELECT to_jsonb(e)=?::jsonb FROM retail_event e WHERE event_id=?")){
                        source.setString(1,r.value());source.setString(2,key[1]);
                        try(var result=source.executeQuery()){if(!result.next()||!result.getBoolean(1))throw new SQLException("Envelope conflicts with ledger");}
                    }
                    try(var project=c.prepareStatement(Broker.PROJECT)){
                        project.setString(1,key[1]);project.setString(2,r.value());project.executeUpdate();
                    }
                }
                c.commit();
                if(!records.isEmpty())consumer.commitSync();
                if(consumer.assignment().containsAll(parts)&&parts.stream().allMatch(p->consumer.position(p)>=end.get(p)))return;
            }
            throw new IllegalStateException("Timed out draining topic");
        }
    }
}
