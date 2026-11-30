package commerceflow;

import java.nio.file.*;
import java.sql.*;
import java.util.*;

public final class RollbackTest {
    static String snapshot(Connection c) throws SQLException {
        try(Statement s=c.createStatement();ResultSet r=s.executeQuery("""
            SELECT jsonb_build_object(
                'events',(SELECT count(*) FROM retail_event),
                'outbox',(SELECT count(*) FROM outbox),
                'daily',(SELECT jsonb_agg(to_jsonb(d) ORDER BY day) FROM daily_ledger d)
            )::text
            """)) {r.next();return r.getString(1);}
    }
    public static void main(String[] args) throws Exception {
        try(var lines=Files.lines(Path.of(args[0]));Connection c=Ledger.connect()){
            Event original=Event.parse(lines.findFirst().orElseThrow());
            // Fault inputs are deliberately altered, never committed as business data.
            Event fresh=new Event("0".repeat(64),original.hash(),original.invoice(),original.sku(),
                original.time(),original.quantity(),original.price());
            Event conflict=new Event(original.id(),"f".repeat(64),original.invoice(),original.sku(),
                original.time(),original.quantity(),original.price());
            String before=snapshot(c);
            for(boolean bulk:new boolean[]{false,true}){
                try {
                    if(bulk) Ledger.applyBulk(c,List.of(fresh,conflict));
                    else Ledger.apply(c,List.of(fresh,conflict));
                    throw new AssertionError("Expected payload conflict");
                } catch(SQLException e){if(!"23505".equals(e.getSQLState()))throw e;}
                if(!before.equals(snapshot(c)))throw new AssertionError("Partial write after conflict");
                try(PreparedStatement s=c.prepareStatement("SELECT count(*) FROM retail_event WHERE event_id=?")){
                    s.setString(1,fresh.id());
                    try(ResultSet r=s.executeQuery()){r.next();if(r.getLong(1)!=0)throw new AssertionError("Fault event persisted");}
                }
                c.rollback();
                System.out.println("Conflict rollback verified: "+(bulk?"bulk":"row"));
            }
        }
    }
}
