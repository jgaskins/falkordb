require "./point"
require "./node"
require "./relationship"
require "./temporal"

module FalkorDB
  alias Value = Union(
    Nil,
    String,
    Int64,
    Bool,
    Float64,
    Array(Value),
    Relationship,
    Node,
    Path,
    Hash(String, Value),
    Point,
    VectorF32,
    LocalDateTime,
    LocalDate,
    LocalTime,
    Duration,
  )
  alias List = Array(Value)
  alias Map = Hash(String, Value)
end
