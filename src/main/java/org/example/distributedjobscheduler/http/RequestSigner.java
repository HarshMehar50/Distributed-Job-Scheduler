package org.example.distributedjobscheduler.http;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.HexFormat;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/*
  Signs a request so that the receiver can tell it comes from this scheduler. The signature covers
  everything the receiver relies on. The URL is included so that one receiver cannot pass a request on to
  another as if it were meant for it.
 */
final class RequestSigner {

    private RequestSigner() {
    }

    static String sign(String secret, String timestamp, String jobId, String fencingToken,
            String method, String url, byte[] body) {
        String head = String.join("\n", timestamp, jobId, fencingToken, method, url) + "\n";
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            mac.update(head.getBytes(StandardCharsets.UTF_8));
            return "v1=" + HexFormat.of().formatHex(mac.doFinal(body));
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

}
