from dataclasses import dataclass


@dataclass(frozen=True)
class Vertex:
    label: str
    file: str
    key: str = "id"


@dataclass(frozen=True)
class Edge:
    label: str
    file: str
    source: str
    target: str
    src: str = "from"
    dst: str = "to"
    reversed: str = "false"


@dataclass(frozen=True)
class Graph:
    vertices: tuple
    edges: tuple


GRAPHS = {
    "graphbench": Graph(
        (
            Vertex("Person", "persons"),
            Vertex("City", "cities"),
            Vertex("State", "states"),
            Vertex("Country", "countries"),
            Vertex("Interest", "interests"),
        ),
        (
            Edge("Follows", "follows", "Person", "Person"),
            Edge("LivesIn", "lives_in", "Person", "City"),
            Edge("HasInterest", "interested_in", "Person", "Interest"),
            Edge("CityIn", "city_in", "City", "State"),
            Edge("StateIn", "state_in", "State", "Country"),
        ),
    ),
    "graphalytics": Graph(
        (Vertex("Vertex", "vertices"),),
        (Edge("Edge", "edges", "Vertex", "Vertex", "src", "dst", "NOT {{directed}}"),),
    ),
    "gap": Graph(
        (Vertex("Vertex", "vertices"),),
        (
            Edge("Kron", "kron", "Vertex", "Vertex", "src", "dst", "true"),
            Edge("Urand", "urand", "Vertex", "Vertex", "src", "dst", "true"),
        ),
    ),
}
