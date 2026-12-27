package org.example.distributedjobscheduler.http;

import java.math.BigInteger;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.hc.client5.http.DnsResolver;

/*
  Looks up host names for HTTP jobs and refuses those that lead into a private network. Otherwise anyone
  who can create jobs could reach internal services through the scheduler (SSRF).

  This happens inside the HTTP client's own lookup, and the client connects to exactly the addresses
  returned here. Checking the host beforehand would not be enough, because a second lookup can give a
  different answer.
 */
class PublicAddressResolver implements DnsResolver {

    static class BlockedAddressException extends UnknownHostException {
        BlockedAddressException(String host) {
            super(host + " is not a public address");
        }
    }

    private record Range(BigInteger prefix, int hostBits) {

        static Range of(String cidr) {
            String[] parts = cidr.split("/");
            try {
                byte[] address = InetAddress.getByName(parts[0]).getAddress();
                int hostBits = address.length * 8 - Integer.parseInt(parts[1]);
                return new Range(new BigInteger(1, address).shiftRight(hostBits), hostBits);
            } catch (UnknownHostException e) {
                throw new IllegalArgumentException(cidr, e);
            }
        }

        boolean contains(BigInteger address) {
            return address.shiftRight(hostBits).equals(prefix);
        }
    }

    // Private, shared, local, documentation, test, multicast and reserved ranges.
    private static final List<Range> BLOCKED_V4 = ranges(
            "0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12",
            "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24", "192.168.0.0/16", "198.18.0.0/15",
            "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3");

    // All public IPv6 addresses are in 2000::/3. The blocked parts can wrap IPv4 addresses or are not public.
    private static final Range PUBLIC_V6 = Range.of("2000::/3");
    private static final List<Range> BLOCKED_V6 = ranges("2001::/23", "2001:db8::/32", "2002::/16", "3fff::/20");

    private final DnsResolver dns;
    private final Set<String> allowedHosts;

    PublicAddressResolver(DnsResolver dns, Set<String> allowedHosts) {
        this.dns = dns;
        this.allowedHosts = allowedHosts;
    }

    @Override
    public InetAddress[] resolve(String host) throws UnknownHostException {
        InetAddress[] addresses = dns.resolve(host);
        if (!allowedHosts.contains(host.toLowerCase(Locale.ROOT))) {
            for (InetAddress address : addresses) {
                if (!isPublic(address)) {
                    throw new BlockedAddressException(host);
                }
            }
        }
        return addresses;
    }

    @Override
    public String resolveCanonicalHostname(String host) throws UnknownHostException {
        return dns.resolveCanonicalHostname(host);
    }

    static boolean isPublic(InetAddress address) {
        // Java already turns IPv4 addresses written as IPv6 (::ffff:127.0.0.1) into IPv4 ones.
        BigInteger number = new BigInteger(1, address.getAddress());
        if (address instanceof Inet4Address) {
            return BLOCKED_V4.stream().noneMatch(range -> range.contains(number));
        }
        return PUBLIC_V6.contains(number) && BLOCKED_V6.stream().noneMatch(range -> range.contains(number));
    }

    private static List<Range> ranges(String... cidrs) {
        return List.of(cidrs).stream().map(Range::of).toList();
    }

}
