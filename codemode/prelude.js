(() => {
    "use strict";

    const { stringify, parse } = JSON;
    const emitHost = globalThis.__codemodeOutput;
    delete globalThis.__codemodeOutput;
    const asString = String;
    const End = Symbol("exit");
    const own = Object.hasOwn;
    const AsyncFunction = (async () => {}).constructor;
    const then = Function.call.bind(Promise.prototype.then);
    const push = Function.call.bind(Array.prototype.push);
    const freeze = Object.freeze;
    const keys = Object.keys;
    const stored = Object.create(null);
    const writes = Object.create(null);
    let storedSize = 0;
    const globals = globalThis;
    const requests = [];
    const pending = Object.create(null);
    let nextID = 0;
    let modelInputSize = 0;
    let outputSize = 0;
    let outputCount = 0;
    let done = false;
    let failure = null;
    let finalWrites = "null";

    function finish(error = null) {
        if (done) return;
        if (error !== null) failure = asString(error).slice(0, 4096);
        else finalWrites = stringify(writes);
        done = true;
    }

    function emit(type, value, mimeType = "") {
        if (done) return;
        outputSize += value.length;
        if (++outputCount > 100000 || outputSize > 16777216) {
            const error = new RangeError("script output exceeded the limit of 16777216 characters or 100000 text(), image(), and console calls");
            finish(error);
            throw error;
        }
        emitHost(type, value, mimeType);
    }

    function render(value) {
        if (value === null || typeof value !== "object" && typeof value !== "function") return asString(value);
        return stringify(value) ?? asString(value);
    }

    function text(value) {
        emit("text", render(value));
    }

    function image(value) {
        let url = typeof value === "string" ? value : value?.image_url;
        if (url === undefined && value?.type === "image" && typeof value.data === "string") {
            url = /^data:/i.test(value.data) ? value.data : "data:;base64," + value.data;
        }
        if (typeof url !== "string") throw new TypeError("image() expects a base64 data URL or an image block");
        if (/^https?:/i.test(url)) throw new TypeError("remote image URLs are not supported");
        const match = /^data:[^,]*;base64,([\s\S]*)$/i.exec(url);
        if (!match) throw new TypeError("image() expects a base64 data URL");
        const data = match[1].replace(/\s+/g, "");
        if (data.length % 4 || !/^[A-Za-z0-9+/]+={0,2}$/.test(data)) {
            throw new TypeError("invalid base64 image data");
        }
        const head = data.slice(0, 16);
        let mimeType;
        if (/^iVBORw0KGg/.test(head)) mimeType = "image/png";
        else if (/^[/]9j[/](?!9)/.test(head)) mimeType = "image/jpeg";
        else if (/^R0lGOD[dl]h/.test(head)) mimeType = "image/gif";
        else if (/^UklG.{8}RUJQ/.test(head)) mimeType = "image/webp";
        else throw new TypeError("image data must be PNG, JPEG, GIF, or WebP");
        emit("image", data, mimeType);
    }

    function exit() {
        finish();
        throw End;
    }

    const console = Object.create(null);
    for (const level of ["log", "info", "warn", "error", "debug"]) {
        console[level] = (...args) => emit("console", args.map(render).join(" "));
    }

    function request(name, args = {}, model = false) {
        return new Promise((resolve, reject) => {
            if (done) return reject(new Error("script has ended"));
            if (nextID >= 32) return reject(new Error("nested tool call limit exceeded"));
            const encoded = stringify(args);
            const limit = (model ? 1024 : 50) * 1024;
            if (encoded === undefined || encoded.length > limit ||
                (model && modelInputSize + encoded.length > 4 * 1024 * 1024)) {
                return reject(new Error("nested tool arguments exceed the byte limit or are not JSON"));
            }
            if (model) modelInputSize += encoded.length;
            const id = ++nextID;
            pending[id] = { resolve, reject };
            push(requests, stringify({ id, name, args: encoded, model }));
        });
    }

    function store(key, value) {
        if (typeof key !== "string") throw new TypeError("store() key must be a string");
        const previous = own(stored, key) ? key.length + stored[key].length : 0;
        if (value === undefined) {
            if (previous !== 0) {
                delete stored[key];
                storedSize -= previous;
                writes[key] = null;
            }
            return;
        }
        const encoded = stringify(value);
        if (encoded === undefined) throw new TypeError("store() value must be JSON-serializable");
        if (encoded.length > 256 * 1024) throw new RangeError("store() value exceeds its size limit");
        const nextSize = storedSize - previous + key.length + encoded.length;
        if (nextSize > 1024 * 1024) throw new RangeError("session store exceeds its size limit");
        stored[key] = encoded;
        writes[key] = encoded;
        storedSize = nextSize;
    }

    function load(key) {
        if (typeof key !== "string") throw new TypeError("load() key must be a string");
        return own(stored, key) ? parse(stored[key]) : undefined;
    }

    const stopWords = new Set("a an and are as at be by for from in is it of on or that the this to with".split(" "));

    function searchTerms(text) {
        const words = text.normalize("NFC").replace(/([a-z0-9])([A-Z])/g, "$1 $2")
            .replace(/([A-Z]+)([A-Z][a-z])/g, "$1 $2").toLowerCase().match(/[\p{L}\p{M}\p{N}]+/gu) ?? [];
        return words.filter(word => !stopWords.has(word)).map(word => {
            if (!/^[a-z0-9]+$/.test(word)) return word;
            if (word.length > 4 && word.endsWith("ies")) return word.slice(0, -3) + "y";
            if (word.length > 4 && /(ches|shes|sses|xes|zes)$/.test(word)) return word.slice(0, -2);
            if (word.length > 3 && word.endsWith("s") && !word.endsWith("ss")) return word.slice(0, -1);
            return word;
        });
    }

    function discovery(catalog, tools) {
        const byName = Object.create(null);
        const documents = [];
        for (const spec of catalog) {
            byName[spec.name] = spec;
            tools[spec.name] = args => request(spec.name, args);
        }
        for (const spec of catalog) {
            if (!own(tools, spec.identifier)) {
                tools[spec.identifier] = tools[spec.name];
                byName[spec.identifier] = spec;
            }
            const name = byName[spec.identifier] === spec ? spec.identifier : spec.name;
            push(documents, { spec, entry: freeze({ name, description: spec.sample }) });
        }
        const describeTool = async name => {
            if (typeof name !== "string") throw new TypeError("describeTool() expects a tool name");
            return byName[name]?.sample;
        };
        const namespaceKey = value => value.trim().toLowerCase().replace(/[^a-z0-9_$]/g, "_");
        const describeNamespace = async name => {
            if (typeof name !== "string") throw new TypeError("describeNamespace() expects a namespace name");
            const key = namespaceKey(name);
            const matches = documents.filter(({ spec }) => spec.namespace && namespaceKey(spec.namespace) === key);
            if (!matches.length) return undefined;
            const { namespace, namespaceDescription } = matches[0].spec;
            const result = { name: namespace, tools: matches.map(({ entry }) => entry.name) };
            if (namespaceDescription) result.description = namespaceDescription;
            return result;
        };
        const searchTools = async (query, options) => {
            if (typeof query !== "string") throw new TypeError("searchTools() expects a query string");
            const limit = options?.limit ?? 8;
            if (!Number.isInteger(limit) || limit <= 0) throw new RangeError("searchTools() limit must be a positive integer");
            const namespace = options?.namespace;
            if (namespace != null && typeof namespace !== "string") throw new TypeError("searchTools() namespace must be a string");
            const terms = new Set(searchTerms(query));
            const filter = namespace && namespaceKey(namespace);
            const matchingNamespace = documents.filter(({ spec }) =>
                !filter || spec.namespace && namespaceKey(spec.namespace) === filter);
            if (!terms.size || !matchingNamespace.length) return [];

            // BM25 over description and input schema, with separate name and namespace weights.
            const corpus = matchingNamespace.map(({ spec, entry }) => {
                const name = new Set(searchTerms(spec.name));
                const local = new Set(searchTerms(spec.name.split("__").pop()));
                const ns = new Set(searchTerms([spec.namespace, spec.namespaceDescription].join(" ")));
                const words = searchTerms(spec.searchText);
                const counts = new Map();
                for (const word of words) counts.set(word, (counts.get(word) ?? 0) + 1);
                return { entry, name, local, ns, counts, length: words.length };
            });
            const avgLength = corpus.reduce((sum, item) => sum + item.length, 0) / corpus.length || 1;
            const idfs = new Map();
            for (const term of terms) {
                const hits = corpus.filter(item => item.name.has(term) || item.counts.has(term) || item.ns.has(term)).length;
                idfs.set(term, Math.log(1 + (corpus.length - hits + 0.5) / (hits + 0.5)));
            }
            const localBonus = [...idfs.values()].reduce((sum, weight) => sum + weight, 0);
            const exactQuery = namespaceKey(query);
            const matches = [];
            for (const item of corpus) {
                let score = 0;
                let covered = 0;
                const norm = 1.2 * (0.25 + 0.75 * item.length / avgLength);
                for (const [term, idf] of idfs) {
                    const count = item.counts.get(term) ?? 0;
                    const weight = 3 * item.name.has(term) + 0.5 * item.ns.has(term) + 2.2 * count / (count + norm);
                    if (weight > 0) covered++;
                    score += idf * weight;
                }
                if (!covered) continue;
                if (item.local.size && [...item.local].every(term => terms.has(term))) score += localBonus;
                const name = namespaceKey(item.entry.name);
                const exact = name === exactQuery || name.endsWith("__" + exactQuery);
                push(matches, { entry: item.entry, exact, covered, score });
            }
            return matches.sort((a, b) => b.exact - a.exact || b.covered - a.covered || b.score - a.score)
                .slice(0, limit).map(item => item.entry);
        };
        return { summaries: documents.map(({ entry }) => entry), describeTool, describeNamespace, searchTools };
    }

    function start({ code, catalog, store: snapshot, modelsEnabled }) {
        for (const key of keys(snapshot)) {
            stored[key] = snapshot[key];
            storedSize += key.length + stored[key].length;
        }
        const tools = Object.create(null);
        const { summaries, describeTool, describeNamespace, searchTools } = discovery(catalog, tools);
        Object.defineProperties(globals, {
            tools: { value: freeze(tools) },
            ALL_TOOLS: { value: freeze(summaries) },
            describeTool: { value: describeTool },
            describeNamespace: { value: describeNamespace },
            searchTools: { value: searchTools },
            text: { value: text },
            image: { value: image },
            console: { value: freeze(console) },
            exit: { value: exit },
            store: { value: store },
            load: { value: load },
        });
        if (modelsEnabled) {
            const invokeModel = (method, args) => request(method, args, true);
            const lookup = async (method, args) => (await invokeModel(method, args)) ?? undefined;
            const modelRef = model => ({ provider: model?.provider, id: model?.id });
            Object.defineProperty(globals, "models", { value: freeze({
                getAvailable: provider => invokeModel("getAvailable", { provider }),
                getAvailableOfType: (type, provider) => invokeModel("getAvailableOfType", { type, provider }),
                getModelsOfType: (type, provider) => invokeModel("getModelsOfType", { type, provider }),
                getModel: (provider, id) => lookup("getModel", { provider, id }),
                getModelOfType: (type, provider, id) => lookup("getModelOfType", { type, provider, id }),
                classify: (model, context) => invokeModel("classify", { model: modelRef(model), context }),
                generateImages: (model, context) => invokeModel("generateImages", { model: modelRef(model), context }),
            }) });
        }
        const run = new AsyncFunction('"use strict";\n' + code);
        then(then(run(), value => {
            if (value !== undefined) text(value);
            finish();
        }), undefined, error => {
            if (done) return;
            let message = "JavaScript threw an error";
            try { message = asString(error); } catch {}
            finish(message);
        });
    }

    // Only the Go host holds this function handle. Script globals expose
    // capability methods, never the controller or pending promise table.
    return input => {
        const message = parse(input);
        switch (message.op) {
        case "start":
            start(message);
            break;
        case "settle": {
            const call = pending[message.id];
            if (call) {
                delete pending[message.id];
                if (message.error !== undefined) call.reject(new Error(message.error));
                else call.resolve(message.value);
            }
            break;
        }
        }
        // These items are already JSON. Join them without invoking a guest
        // toJSON hook on the private queues or on the bridge envelope.
        const take = queue => {
            let items = "";
            for (let i = 0; i < queue.length; i++) {
                if (i) items += ",";
                items += queue[i];
            }
            queue.length = 0;
            return items;
        };
        return '{"done":' + done + ',"error":' + stringify(failure) +
            ',"requests":[' + take(requests) + '],"writes":' + finalWrites + '}';
    };
})()
