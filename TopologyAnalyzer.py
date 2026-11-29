import json

import networkx as nx


class TopologyAnalyzer:
    def __init__(self, topology_file):
        with open(topology_file, encoding="utf-8") as source:
            topology = json.load(source)

        self.graph = nx.Graph()
        for link in topology["links"]:
            self.graph.add_edge(link["source"], link["target"], delay_ms=link["delay_ms"])

        self.ip_to_host = {info["ip"]: name for name, info in topology["hosts"].items()}
        self.routes = {}

    def route(self, source_ip, destination_ip):
        source = self.ip_to_host.get(source_ip)
        destination = self.ip_to_host.get(destination_ip)
        if source is None or destination is None:
            return None
        if source not in self.routes:
            self.routes[source] = nx.single_source_dijkstra(self.graph, source, weight="delay_ms")
        distances, paths = self.routes[source]
        if destination not in distances:
            return None
        return round(distances[destination], 6), paths[destination]

    def path(self, source_ip, destination_ip):
        return self.route(source_ip, destination_ip)[1]

    def latency(self, source_ip, destination_ip):
        return self.route(source_ip, destination_ip)[0]

    def rpc_delay(self, source_ip, destination_ip):
        route = self.route(source_ip, destination_ip)
        return round(2 * route[0], 6) if route else None
