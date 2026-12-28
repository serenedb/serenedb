import struct

from sqllogic_gen import Test

HIERARCHICAL, SOFTMAX = 1, 3
SUPERVISED = 3
LABELS = ((b"__label__x", 2), (b"__label__y", 1))
DEEP_LABELS = 100000


def floats(value, count):
    return struct.pack("<f", value) * count


def dense(rows, cols, value=0.5, claimed_rows=None):
    return (struct.pack("<?2q", False, rows if claimed_rows is None else claimed_rows, cols) +
            floats(value, rows * cols))


def rows_of(cols, *values):
    return (struct.pack("<?2q", False, len(values), cols) +
            b"".join(floats(value, cols) for value in values))


def quantized(rows, cols, quantizer_cols, centroids=None):
    codes = rows * quantizer_cols
    return (struct.pack("<??2qi", True, False, rows, cols, codes) + b"\1" * codes +
            struct.pack("<4i", quantizer_cols, quantizer_cols, 1, 1) +
            floats(0.5, 256 * quantizer_cols if centroids is None else centroids))


def dictionary(labels, size=None, words=1, label_count=None):
    label_count = len(labels) if label_count is None else label_count
    return (struct.pack("<3i2q", words + label_count if size is None else size, words,
                        label_count, 100, -1) +
            b"ab\0" + struct.pack("<qb", 10, 0) +
            b"".join(label + b"\0" + struct.pack("<qb", count, 1) for label, count in labels))


def arguments(dim=4, loss=SOFTMAX, bucket=0, maxn=0):
    return struct.pack("<2i12id", 793712314, 12, dim, 5, 5, 1, 5, 1, loss, SUPERVISED, bucket, 0,
                       maxn, 100, 1e-4)


def model(labels=LABELS, inputs=None, outputs=None, words=None, **args):
    dim = args.get("dim", 4)
    return (arguments(**args) + (dictionary(labels) if words is None else words) +
            (dense(1, dim) if inputs is None else inputs) +
            (dense(len(labels), dim) if outputs is None else outputs))


t = Test("classify_text loads fastText models with any label counts and refuses a damaged one, "
         "whose numbers point outside of the file or of each other.")
t.control("substitution on")


def write(name, content):
    t.statement(f"COPY (SELECT decode({content}, 'hex')) "
                f"TO '${{__TEST_DIR__}}/{name}.bin' (FORMAT BLOB)")


def classify(name):
    return (f"SELECT classify_text('ab', model_location := '${{__TEST_DIR__}}/{name}.bin', "
            "top_k := 1) AS label")


t.section("Models that load.")
many = [(b"__label__%d" % i, 2 ** 63 - 1) for i in range(4)]
y_wins = rows_of(4, 0.25, 0.5)
for name, data, label in [
    ("softmax", model(outputs=y_wins), "__label__y"),
    ("hierarchical", model(loss=HIERARCHICAL), "__label__x"),
    ("huge_counts", model([(label, 10 ** 15) for label, _ in LABELS], loss=HIERARCHICAL),
     "__label__x"),
    ("largest_counts", model(many, loss=HIERARCHICAL), "__label__0"),
    ("quantized", model(inputs=quantized(1, 4, 4), outputs=y_wins), "__label__y"),
]:
    write(name, f"'{data.hex()}'")
    t.expect(classify(name), ["label"], [["{" + label + "}"]])

t.section("Labels without a count make a tree as deep as there are labels.")
write("deep_tree",
      f"'{(arguments(dim=1, loss=HIERARCHICAL) + dictionary((), label_count=DEEP_LABELS)).hex()}' || "
      "(SELECT string_agg(encode(('__label__' || i)::BYTEA, 'hex') || repeat('00', 9) || '01', '' "
      f"ORDER BY i) FROM generate_series(0, {DEEP_LABELS - 1}) t(i)) || "
      f"'{(dense(1, 1) + dense(0, 1, claimed_rows=DEEP_LABELS)).hex()}' || "
      f"repeat('{floats(-90, 1).hex()}', {DEEP_LABELS})")
t.expect(classify("deep_tree"), ["label"], [[f"{{__label__{DEEP_LABELS - 1}}}"]])

t.section("Damaged models.")
for name, data, error in [
    ("empty", b"", "the file ends early"),
    ("subwords_without_buckets", model(maxn=-1), "the arguments are out of range"),
    ("negative_subword_length", model(maxn=-1, bucket=2000000000), "the arguments are out of range"),
    ("too_many_buckets", model(bucket=2 ** 31 - 1), "the dictionary is too large"),
    ("wide_input", model(inputs=quantized(1, 4, 8)), "a product quantizer has inconsistent sizes"),
    ("wide_output", model(inputs=quantized(1, 4, 4), outputs=quantized(2, 4, 8)),
     "a product quantizer has inconsistent sizes"),
    ("claimed_entries", model(words=dictionary(LABELS, words=2 ** 31 - 3)), "the file ends early"),
    ("claimed_rows", model(inputs=dense(1, 4, claimed_rows=2 ** 40)), "the file ends early"),
    ("claimed_centroids", model(dim=2 ** 29, inputs=struct.pack("<??2qi", True, False, 0, 2 ** 29, 0) +
                                struct.pack("<4i", 2 ** 29, 1, 2 ** 29, 2 ** 29), outputs=b""),
     "the file ends early"),
]:
    write(name, f"'{data.hex()}'")
    t.error(classify(name), f"failed to load fasttext model from: .*: {error}")
t.write()
