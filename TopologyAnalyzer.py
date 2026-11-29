import json
import networkx as nx


class TopologyAnalyzer:
    def __init__(self, topology_file):
        with open(topology_file) as f:
            self.topology = json.load(f)

        self.graph = nx.Graph()

        for link in self.topology["links"]:
            self.graph.add_edge(
                link["source"],
                link["target"],
                delay_ms=link["delay_ms"]
            )

        self.ip_to_host = {
            info["ip"]: name
            for name, info in self.topology["hosts"].items()
        }

    def path(self, source_ip, destination_ip):
        source = self.ip_to_host[source_ip]
        dest = self.ip_to_host[destination_ip]

        return nx.shortest_path(
            self.graph,
            source,
            dest,
            weight="delay_ms"
        )

    def latency(self, source_ip, destination_ip):
        source = self.ip_to_host[source_ip]
        dest = self.ip_to_host[destination_ip]

        return nx.shortest_path_length(
            self.graph,
            source,
            dest,
            weight="delay_ms"
        )

    def rpc_delay(self, source_ip, destination_ip):
        # Request path + response path
        return (
            self.latency(source_ip, destination_ip)
            + self.latency(destination_ip, source_ip)
        )
