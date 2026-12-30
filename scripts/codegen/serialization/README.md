These JSON files define what the nodes of parsed trees, bound expressions, logical plans and types write and read.

The build generates `Serialize`, `Deserialize` and the `Copy` of logical operators from them with `scripts/codegen/generate_serialization.py`, and `Equals`, `Hash`, `Children` and `Copy` of parsed expressions with `scripts/codegen/generate_util.py`.

A class:

- `class`, `includes`: its name and the headers that declare it.
- `pointer_type`: `none` for a class that is read as a value, `std::unique_ptr` otherwise.
- `members`, `constructor`: what it holds, and which of the members its constructor takes.
- `class_type`: makes it a base class. The member of this name tells its children apart.
- `base`, `enum`: the base class of a child and the values that stand for it.
- `set_parameters`: members of a base class that the constructors of its children take.
- `custom_implementation`: `Serialize` and `Deserialize` are written by hand.
- `custom_switch_code`: how a base class reads the child, when it isn't by the child's `Deserialize`.
- `write_only`: nothing reads it back. The children of a base class inherit it.
- `copied`: the children of the base class get a `Copy`.
- `text`: the fields that JSON has instead of the `members`. The JSON of a statement (`json_serialize_sql`) is an interface that other tools read and write, in DuckDB's format, so it changes only when DuckDB's does, and nothing that only our catalog understands belongs into it.

A member:

- `id`, `name`, `type`: a `*` in the type stands for `std::unique_ptr`. The `id` stays with the member forever.
- `default`: isn't written, and is taken when the member is missing.
- `property`: where the class keeps it, when that isn't `name`. `serialize_property`: only for writing.
- `base`: reads it as its base class.
- `serialize_skip`: isn't written, takes part only in the other generated functions.
- `equals_skip`, `hash_skip`, `accessor`, `accessor_mut`, `nullable`: for parsed expressions.

A field of `text` is the name of a member, or a field of its own with `name`, `type`, `default`, `property` and `serialize_property`, and:

- `setter`: the function of `server/parser/text_form.hpp` that takes what was read. A field without `property` and `setter` is only written.
- `optional`: written only when it isn't empty, for what DuckDB doesn't have.
- `parts`: for a qualified name, the fields that hold its database, schema and name. They are read when the whole name isn't there. `optional`: both may be missing.
