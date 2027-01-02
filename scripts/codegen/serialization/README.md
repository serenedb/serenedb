These JSON files define what the nodes of parsed trees, bound expressions, logical plans and types hold. `server/sql_text.json` has the statements that nothing else is generated for than their text.

The build generates `Serialize` and `Deserialize` of every class from them with `scripts/codegen/generate_serialization.py`, and the `functions` that a class or its base class asks for. The class only declares them.

`server/serialization/children.gen.inc` has the expressions, queries and relations that every query node, relation and result modifier holds, for a class that walks over a parsed tree and includes the file in its body.

A new member goes into the list, also when nothing writes it to disk (`serialize_skip`): what isn't in the list is neither compared nor copied, and no walk visits it.

A class:

- `class`, `includes`: its name and the headers that declare it.
- `pointer_type`: `none` for a class that is read as a value, `std::unique_ptr` otherwise.
- `members`, `constructor`: what it holds, and which of the members its constructor takes. A member that a base class holds but doesn't write stands in the base class with `serialize_skip`, and again in the children that write it.
- `class_type`: makes it a base class. The member of this name tells its children apart.
- `base`, `enum`: the base class of a child and the values that stand for it. A class with a `base` and a `class_type` only tells its children apart, by a member the base class passes on in `set_parameters`.
- `set_parameters`: members of a base class that the constructors of its children take.
- `custom_implementation`: `Serialize` and `Deserialize` are written by hand, or nothing needs them.
- `custom_switch_code`: how a base class reads the child, when it isn't by the child's `Deserialize`.
- `write_only`: nothing reads it back. The children of a base class inherit it.
- `functions`: what else is generated. The children of a base class inherit the list, and one that writes a function by hand has its own list without it.
  - `Equals`: compares the members, small ones first.
  - `Hash`: `HashTo`, over what `Equals` compares.
  - `Copy`: copies the members, and `CopyBase` those of the base class.
  - `Children`: `Children` and `ChildrenMutable` of the base class.
- `copied`: the children of the base class get a `Copy`, for logical operators.
- `children`: the order in which a walk visits the members that hold expressions, queries or relations, when it isn't that of `members`. `scoped_children`: the order for a walk that has to know a relation before the expressions that use it. Both name all such members.
- `to_string`: the SQL text of the class, for a generated `ToString`. It is written like the syntax in the docs:
  - `{member}` is printed by its type: a name in quotes where it needs them, a node by its own `ToString`, a list with `, ` between its entries, an enum by its name. Any expression of C++ can stand there, such as `{target.object}`.
  - `{member:'}` is a text literal, `{member:name}` a name, `{member:label}` the name of an option and `{member:raw}` the text as it is. A text or a list of texts needs one of them.
  - `{member:YES/NO}` is the first word for true and the second for false.
  - `{NOUN:head}` is the start of a `CREATE`, up to the name of the object.
  - `[...]` is left out when its first member is empty, missing or false. `[member?...]` names the member that decides, `[!member?...]` is the opposite, and `[member=Value?...]` compares an enum.
  - `[...|...|...]` takes the first part whose member is there. The last one without a member before a `?` is taken when none of the others is.
- `text`: the fields that JSON has instead of the `members`. The JSON of a statement (`json_serialize_sql`) is an interface that other tools read and write, in DuckDB's format, so it changes only when DuckDB's does, and nothing that only our catalog understands belongs into it.

A member:

- `id`, `name`, `type`: a `*` in the type stands for `std::unique_ptr`. The `id` stays with the member forever.
- `default`: isn't written, and is taken when the member is missing.
- `property`: where the class keeps it, when that isn't `name`. `serialize_property`: only for writing.
- `base`: reads it as its base class.
- `nullable`: a part of a statement that may be missing.
- `serialize_skip`: isn't written, takes part only in the other generated functions.
- `equals_skip`: two nodes that differ only here are equal.
- `named`: a list of expressions whose names count too, such as the columns of a SELECT.
- `accessor`, `accessor_mut`: how `Children` and `ChildrenMutable` get at it, a walk by `accessor_mut`.

A field of `text` is the name of a member, or a field of its own with `name`, `type`, `default`, `property` and `serialize_property`, and:

- `setter`: the function of `server/parser/text_form.hpp` that takes what was read. A field without `property` and `setter` is only written.
- `optional`: written only when it isn't empty, for what DuckDB doesn't have.
- `parts`: for a qualified name, the fields that hold its database, schema and name. They are read when the whole name isn't there. `optional`: both may be missing.
