package commerceflow;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.HexFormat;

record Event(String id, String hash, String invoice, String sku, LocalDateTime time, long quantity, BigDecimal price) {
    static Event parse(String line) {
        String[] p = line.split("\t", -1);
        if (p.length != 6 || !p[0].matches("[a-f0-9]{64}")) throw new IllegalArgumentException("Invalid event record");
        String invoice = decode(p[1]), sku = decode(p[2]);
        if (invoice.isBlank() || sku.isBlank() || invoice.length() > 256 || sku.length() > 256 || invoice.indexOf(0) >= 0 || sku.indexOf(0) >= 0)
            throw new IllegalArgumentException("Invalid identifier");
        return new Event(p[0], sha256(line), invoice, sku, LocalDateTime.parse(p[3]), Long.parseLong(p[4]), new BigDecimal(p[5]));
    }
    boolean cancellation() { return invoice.regionMatches(true, 0, "c", 0, 1); }
    private static String decode(String s) { return new String(Base64.getDecoder().decode(s), StandardCharsets.UTF_8); }
    private static String sha256(String s) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8))); }
        catch (java.security.NoSuchAlgorithmException e) { throw new AssertionError(e); }
    }
}
