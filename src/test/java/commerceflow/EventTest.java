package commerceflow;

import java.math.BigDecimal;

public class EventTest {
    public static void main(String[] args) {
        // Small protocol fixtures only; not workload or product data.
        String valid="a".repeat(64)+"\tQzE=\tU0tV\t2011-01-01T10:00:00\t-2\t1.234";
        Event e=Event.parse(valid);
        if (!e.cancellation() || e.quantity()!=-2 || !e.price().equals(new BigDecimal("1.234")) || e.hash().length()!=64) throw new AssertionError();
        if(!Event.parse(valid).hash().equals(e.hash())) throw new AssertionError();
        if(Event.parse(valid.replace("1.234","1.235")).hash().equals(e.hash())) throw new AssertionError();
        for(String invalid:new String[]{"bad",valid.replace("-2","abc"),valid.replace("QzE=","!")}) {
            try {Event.parse(invalid);throw new AssertionError("accepted invalid record");}catch(IllegalArgumentException expected){}
        }
        System.out.println("Event protocol checks passed");
    }
}
