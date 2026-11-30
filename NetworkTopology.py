
import heapq
import ipaddress
import json
import random

from mininet.net import Mininet
from mininet.node import Node, OVSSwitch
from mininet.link import TCLink


HOST_LINK_DELAY_MS = 1.5


def enable_packet_loss(hosts, percent):
    for host in hosts:
        interface = host.defaultIntf()
        # The host link uses Mininet's root netem qdisc. Change it in place,
        # keeping the delay recorded in the topology.
        output, error, status = host.pexec(
            "tc", "qdisc", "change", "dev", interface.name, "root", "handle", "10:",
            "netem", "delay", f"{HOST_LINK_DELAY_MS}ms", "loss", "random", f"{percent:g}%",
        )
        if status != 0:
            detail = (error or output).strip()
            if isinstance(detail, bytes):
                detail = detail.decode(errors="replace")
            raise RuntimeError(f"Could not set packet loss on {host.name}/{interface.name}: {detail}")


def CreateNetwork(router_count, host_count, extra_links=0, seed=None, topology_file=None):
    if not 2 <= router_count <= 254:
        raise ValueError("router_count must be between 2 and 254")
    if host_count < 1:
        raise ValueError("host_count must be positive")

    net = Mininet(
        topo=None,
        build=False,
        controller=None,
        switch=OVSSwitch,
        link=TCLink
    )
    try:
        return _configure_network(net, router_count, host_count, extra_links, seed, topology_file)
    except BaseException:
        net.stop()
        raise


def _configure_network(net, router_count, host_count, extra_links, seed, topology_file):
    OVSSwitch.setup()
    rng = random.Random(seed)
    links = []

    def add_link(source, target, delay_ms):
        link = net.addLink(source, target, delay=f"{delay_ms}ms")
        links.append({"source": source.name, "target": target.name, "delay_ms": delay_ms})
        return link

    # Create routers and their LAN switches
    routers = []
    switches = []
    lan_links = []

    for i in range(router_count):
        r = net.addHost(f"r{i+1}", cls=Node, ip="0.0.0.0")
        s = net.addSwitch(f"s{i+1}", failMode="standalone")

        link = add_link(r, s, 0.5)

        routers.append(r)
        switches.append(s)
        lan_links.append(link)

    # Connected ring of routers
    edges = {
        tuple(sorted((i, (i + 1) % router_count)))
        for i in range(router_count)
        if i != (i + 1) % router_count
    }

    # Add random extra connections
    possible = [
        (i, j)
        for i in range(router_count)
        for j in range(i + 1, router_count)
        if (i, j) not in edges
    ]

    if extra_links > len(possible) or extra_links < 0:
        raise ValueError("Invalid extra_links count")

    edges.update(rng.sample(possible, extra_links))

    # Each router-to-router link gets a /30 subnet
    subnets = ipaddress.IPv4Network("172.16.0.0/12").subnets(
        new_prefix=30
    )

    graph = {i: [] for i in range(router_count)}
    router_links = []

    for a, b in sorted(edges):
        subnet = next(subnets)
        ip_a, ip_b = [str(ip) for ip in subnet.hosts()]
        delay = round(rng.uniform(10, 80), 2)
        link = add_link(routers[a], routers[b], delay)

        router_links.append((a, b, link, ip_a, ip_b))

        graph[a].append((b, delay, ip_b, link.intf1.name))
        graph[b].append((a, delay, ip_a, link.intf2.name))

    # Randomly attach hosts to router LANs
    hosts = []
    host_links = []
    counts = [0] * router_count

    for i in range(host_count):
        r = rng.randrange(router_count)
        counts[r] += 1

        if counts[r] > 65533:
            raise ValueError("Too many hosts on one LAN")

        subnet = ipaddress.IPv4Network(f"10.{r+1}.0.0/16")
        ip = str(subnet.network_address + counts[r] + 1)

        h = net.addHost(f"h{i+1}", ip=f"{ip}/16")
        link = add_link(h, switches[r], HOST_LINK_DELAY_MS)

        hosts.append(h)
        host_links.append((h, r, link, ip))

    # Start Mininet
    net.build()
    net.start()

    # Configure router LAN interfaces
    for i, router in enumerate(routers):
        router.setIP(
            f"10.{i+1}.0.1/16",
            intf=lan_links[i].intf1
        )

        router.cmd("sysctl -w net.ipv4.ip_forward=1")
        router.cmd("sysctl -w net.ipv4.conf.all.rp_filter=0")
        router.cmd("sysctl -w net.ipv4.conf.default.rp_filter=0")

    # Configure inter-router interfaces
    for a, b, link, ip_a, ip_b in router_links:
        routers[a].setIP(f"{ip_a}/30", intf=link.intf1)
        routers[b].setIP(f"{ip_b}/30", intf=link.intf2)

    # Configure host interfaces and default gateways
    for h, r, link, ip in host_links:
        h.setIP(f"{ip}/16", intf=link.intf1)
        h.cmd(f"ip route replace default via 10.{r+1}.0.1")

    # Dijkstra: install shortest-delay routes to each LAN
    for source in range(router_count):
        distances = {source: 0}
        first_hop = {}
        queue = [(0, source)]

        while queue:
            dist, current = heapq.heappop(queue)

            if dist > distances[current]:
                continue

            for neighbor, delay, next_ip, intf in graph[current]:
                new_dist = dist + delay

                if new_dist < distances.get(neighbor, float("inf")):
                    distances[neighbor] = new_dist

                    first_hop[neighbor] = (
                        (next_ip, intf)
                        if current == source
                        else first_hop[current]
                    )

                    heapq.heappush(queue, (new_dist, neighbor))

        for dest in range(router_count):
            if dest == source:
                continue

            next_ip, intf = first_hop[dest]

            routers[source].cmd(
                f"ip route replace 10.{dest+1}.0.0/16 "
                f"via {next_ip} dev {intf}"
            )

    if topology_file is not None:
        topology = {
            "seed": seed,
            "hosts": {host.name: {"ip": ip} for host, _, _, ip in host_links},
            "routers": [router.name for router in routers],
            "switches": [switch.name for switch in switches],
            "links": links,
        }
        topology_file.write_text(json.dumps(topology, indent=2) + "\n", encoding="utf-8")

    print(f"Created {router_count} routers, {host_count} hosts")
    print(f"Inter-router links: {len(edges)}")

    return net, hosts
