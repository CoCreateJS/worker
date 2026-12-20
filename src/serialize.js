// Experimental graph codec. Metadata is UTF-8 JSON; ArrayBuffers are raw sections.
const viewTypes = [
    Int8Array, Uint8Array, Uint8ClampedArray, Int16Array, Uint16Array,
    Int32Array, Uint32Array, Float32Array, Float64Array, BigInt64Array,
    BigUint64Array, DataView, globalThis.Float16Array
].filter(Boolean);
const typedArrays = new Map(viewTypes.map(type => [type.name, type]));
const viewPrototypes = new Map(viewTypes.map(type => [type.prototype, type]));
const errorTypes = [Error, TypeError, RangeError, ReferenceError, SyntaxError, URIError, EvalError, AggregateError];
const errors = new Map(errorTypes.map(type => [type.name, type]));
const errorPrototypes = new Map(errorTypes.map(type => [type.prototype, type]));
// Experimental resource ceilings; the bridge may impose a smaller packet capacity.
const maxMetadata = 16 * 1024 * 1024;
const maxBinary = 64 * 1024 * 1024;
const maxNodes = 100000;
const maxDepth = 256;
// Graph references flatten metadata: the deepest valid token is six arrays deep.
const maxJSONDepth = 6;
const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

export function serialize(value) {
    const seen = new Map();
    const nodes = [];
    const sections = [];
    let size = 0;

    function properties(value) {
        return Object.keys(value).map(key => {
            const descriptor = Object.getOwnPropertyDescriptor(value, key);
            if (!("value" in descriptor)) throw new TypeError("Unsupported accessor");
            return [key, encode(descriptor.value)];
        });
    }

    let depth = 0;
    function encode(value) {
        if (depth >= maxDepth) throw new RangeError("Graph too deep");
        depth++;
        try { return encodeValue(value); }
        finally { depth--; }
    }

    function encodeValue(value) {
        if (value === null || typeof value === "string" || typeof value === "boolean")
            return value;
        if (typeof value === "number")
            return Number.isFinite(value) && !Object.is(value, -0) ? value : ["n", Object.is(value, -0) ? "-0" : String(value)];
        if (value === undefined) return ["u"];
        if (typeof value === "bigint") return ["i", String(value)];
        if (typeof value !== "object") throw new TypeError("Unsupported value");
        if (seen.has(value)) return ["r", seen.get(value)];

        if (nodes.length >= maxNodes) throw new RangeError("Too many nodes");
        const id = nodes.length;
        seen.set(value, id);
        nodes.push(null);
        const prototype = Object.getPrototypeOf(value);
        const viewType = viewPrototypes.get(prototype);
        const errorType = errorPrototypes.get(prototype);
        let node;

        if (!viewType && Object.getOwnPropertySymbols(value).length) throw new TypeError("Unsupported symbol property");
        if (prototype === Array.prototype) node = ["a", value.length, properties(value)];
        else if (prototype === Object.prototype || prototype === null)
            node = ["o", prototype === null, properties(value)];
        else if (errorType) {
            const entries = Object.getOwnPropertyNames(value).map(key => {
                const descriptor = Object.getOwnPropertyDescriptor(value, key);
                if (!("value" in descriptor) && key !== "stack") throw new TypeError("Unsupported accessor");
                return [key, encode(value[key]), descriptor.enumerable];
            });
            node = ["e", errorType.name, entries];
        }
        else if (prototype === Date.prototype) node = ["d", encode(value.getTime())];
        else if (prototype === RegExp.prototype) node = ["x", value.source, value.flags, encode(value.lastIndex)];
        else if (prototype === Map.prototype)
            node = ["m", Array.from(value, ([key, item]) => [encode(key), encode(item)])];
        else if (prototype === Set.prototype) node = ["s", Array.from(value, encode)];
        else if (prototype === ArrayBuffer.prototype) {
            if (value.resizable) throw new TypeError("Unsupported resizable buffer");
            const bytes = new Uint8Array(value);
            node = ["b", size, bytes.length];
            sections.push(bytes);
            size += bytes.length;
            if (size > maxBinary) throw new RangeError("Binary data too large");
        } else if (viewType && ArrayBuffer.isView(value))
            node = ["v", viewType.name, encode(value.buffer), value.byteOffset, viewType === DataView ? value.byteLength : value.length];
        else throw new TypeError("Unsupported object type");

        // Views serialize only their intrinsic buffer, offset and length.
        // Do not enumerate numeric indices or custom properties.
        if (!viewType && node[0] !== "a" && node[0] !== "o" && node[0] !== "e" && Object.keys(value).length)
            throw new TypeError("Unsupported built-in property");

        nodes[id] = node;
        return ["r", id];
    }

    const root = encode(value);
    const metadata = encoder.encode(JSON.stringify([root, nodes]));
    if (metadata.length > maxMetadata) throw new RangeError("Metadata too large");
    const bytes = new Uint8Array(4 + metadata.length + size);
    new DataView(bytes.buffer).setUint32(0, metadata.length);
    bytes.set(metadata, 4);
    let offset = 4 + metadata.length;
    for (const section of sections) {
        bytes.set(section, offset);
        offset += section.length;
    }
    return bytes;
}

function parseMetadata(bytes) {
    // Snapshot shared input so validation and parsing see the same bytes.
    const source = decoder.decode(bytes.buffer instanceof ArrayBuffer ? bytes : new Uint8Array(bytes));
    let depth = 0;
    let quoted = false;
    for (let i = 0; i < source.length; i++) {
        const code = source.charCodeAt(i);
        if (quoted) {
            if (code === 92) i++;
            else if (code === 34) quoted = false;
        } else if (code === 34) quoted = true;
        else if (code === 91 || code === 123) {
            if (++depth > maxJSONDepth) throw new RangeError("Metadata too deep");
        } else if (code === 93 || code === 125) {
            if (--depth < 0) throw new SyntaxError("Invalid metadata");
        }
    }
    if (quoted || depth !== 0) throw new SyntaxError("Invalid metadata");
    return JSON.parse(source);
}

export function deserialize(bytes) {
    if (!(bytes instanceof Uint8Array) || bytes.length < 4) throw new TypeError("Invalid packet");
    const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(0);
    if (length > maxMetadata || bytes.length - 4 - length > maxBinary || length > bytes.length - 4) throw new RangeError("Invalid metadata length");
    const metadata = bytes.subarray(4, 4 + length);
    const graph = parseMetadata(metadata);
    if (!Array.isArray(graph) || graph.length !== 2 || !Array.isArray(graph[1]))
        throw new TypeError("Invalid graph");
    const [root, nodes] = graph;
    if (nodes.length > maxNodes) throw new RangeError("Too many nodes");
    const binary = bytes.subarray(4 + length);
    const values = new Array(nodes.length);
    const pending = Symbol("pending");
    const arities = { a: 3, o: 3, d: 2, x: 4, m: 2, s: 2, b: 3, v: 5, e: 3 };
    let offset = 0;
    for (const node of nodes) {
        if (!Array.isArray(node) || !Object.hasOwn(arities, node[0]) || node.length !== arities[node[0]])
            throw new TypeError("Invalid node");
        if (node[0] === "b") {
            if (node[1] !== offset || !Number.isSafeInteger(node[2]) || node[2] < 0 || node[2] > binary.length - offset)
                throw new RangeError("Invalid binary section");
            offset += node[2];
        }
    }
    if (offset !== binary.length) throw new RangeError("Invalid binary length");

    function decode(value) {
        if (!Array.isArray(value)) {
            if (value === null || ["string", "number", "boolean"].includes(typeof value)) return value;
            throw new TypeError("Invalid value");
        }
        if (value.length !== (value[0] === "u" ? 1 : 2)) throw new TypeError("Invalid value length");
        switch (value[0]) {
            case "u": return undefined;
            case "i":
                if (typeof value[1] !== "string" || !/^-?(0|[1-9][0-9]*)$/.test(value[1])) throw new TypeError("Invalid bigint");
                return BigInt(value[1]);
            case "n":
                if (!["NaN", "Infinity", "-Infinity", "-0"].includes(value[1])) throw new TypeError("Invalid number");
                return Number(value[1]);
            case "r": return resolve(value[1]);
            default: throw new TypeError("Invalid value tag");
        }
    }

    function properties(target, entries) {
        if (!Array.isArray(entries)) throw new TypeError("Invalid properties");
        for (const entry of entries) {
            if (!Array.isArray(entry) || entry.length !== 2) throw new TypeError("Invalid property");
            const [key, value] = entry;
            if (typeof key !== "string" || Object.hasOwn(target, key)) throw new TypeError("Invalid property");
            Object.defineProperty(target, key, { value: decode(value), enumerable: true, writable: true, configurable: true });
        }
    }

    let depth = 0;
    let visited = 0;
    function resolve(id) {
        if (depth >= maxDepth) throw new RangeError("Graph too deep");
        depth++;
        try { return resolveNode(id); }
        finally { depth--; }
    }

    function resolveNode(id) {
        if (!Number.isSafeInteger(id) || id < 0 || id >= nodes.length) throw new RangeError("Invalid reference");
        if (Object.hasOwn(values, id)) {
            if (values[id] === pending) throw new TypeError("Invalid circular reference");
            return values[id];
        }
        values[id] = pending;
        visited++;
        if (!Array.isArray(nodes[id])) throw new TypeError("Invalid node");
        const [tag, a, b, c, d] = nodes[id];
        let value;
        switch (tag) {
            case "a":
                if (!Number.isInteger(a) || a < 0 || a > 0xffffffff) throw new RangeError("Invalid array length");
                value = values[id] = new Array(a);
                properties(value, b);
                if (value.length !== a) throw new RangeError("Invalid array length");
                break;
            case "o":
                if (typeof a !== "boolean") throw new TypeError("Invalid object prototype");
                value = values[id] = Object.create(a ? null : Object.prototype);
                properties(value, b);
                break;
            case "e": {
                const type = errors.get(a);
                if (!type || !Array.isArray(b)) throw new TypeError("Invalid error");
                value = values[id] = type === AggregateError ? new type([]) : new type();
                for (const key of Object.getOwnPropertyNames(value)) delete value[key];
                for (const entry of b) {
                    if (!Array.isArray(entry) || entry.length !== 3 || typeof entry[0] !== "string" ||
                        typeof entry[2] !== "boolean" || Object.hasOwn(value, entry[0])) throw new TypeError("Invalid error property");
                    Object.defineProperty(value, entry[0], { value: decode(entry[1]), enumerable: entry[2], writable: true, configurable: true });
                }
                break;
            }
            case "d": {
                const time = decode(a);
                if (typeof time !== "number") throw new TypeError("Invalid date");
                value = new Date(time);
                break;
            }
            case "x":
                if (typeof a !== "string" || typeof b !== "string") throw new TypeError("Invalid regexp");
                value = values[id] = new RegExp(a, b);
                value.lastIndex = decode(c);
                break;
            case "m":
                value = values[id] = new Map();
                if (!Array.isArray(a)) throw new TypeError("Invalid map");
                for (const entry of a) {
                    if (!Array.isArray(entry) || entry.length !== 2) throw new TypeError("Invalid map entry");
                    value.set(decode(entry[0]), decode(entry[1]));
                }
                break;
            case "s":
                value = values[id] = new Set();
                if (!Array.isArray(a)) throw new TypeError("Invalid set");
                for (const item of a) value.add(decode(item));
                break;
            case "b":
                if (!Number.isSafeInteger(a) || !Number.isSafeInteger(b) || a < 0 || b < 0 || a > binary.length - b)
                    throw new RangeError("Invalid binary section");
                value = new Uint8Array(binary.subarray(a, a + b)).buffer;
                break;
            case "v": {
                const type = typedArrays.get(a);
                const buffer = decode(b);
                if (!type || !(buffer instanceof ArrayBuffer) || !Number.isSafeInteger(c) || !Number.isSafeInteger(d) || c < 0 || d < 0)
                    throw new TypeError("Invalid binary view");
                value = new type(buffer, c, d);
                break;
            }
            default: throw new TypeError("Invalid node tag");
        }
        return values[id] = value;
    }

    const result = decode(root);
    if (visited !== nodes.length) throw new TypeError("Unreachable graph nodes");
    return result;
}
