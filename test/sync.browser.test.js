import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { accessSync, constants, readFileSync } from "node:fs";
import { delimiter, dirname, join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const testDirectory = dirname(fileURLToPath(import.meta.url));
const packageDirectory = resolve(testDirectory, "..");
const chromium = findChromium();
const playwright = await loadPlaywright();

test("native browser synchronous Worker execution contract", {
	skip: !chromium || !playwright
		? "Set CHROMIUM_BIN and PLAYWRIGHT_MODULE to run the native Chromium Worker fixture"
		: false
}, async () => {
	const fixture = await readFile(join(testDirectory, "fixtures", "sync.browser.html"), "utf8");
	const server = createServer((request, response) => {
		const pathname = new URL(request.url, "http://localhost").pathname;
		const headers = {
			"Cross-Origin-Opener-Policy": "same-origin",
			"Cross-Origin-Embedder-Policy": "require-corp",
			"Cache-Control": "no-store"
		};

		if (pathname === "/fixture.html") return send(response, 200, "text/html", fixture, headers);

		const sourceFiles = {
			"/worker/src/client.js": join(packageDirectory, "src", "client.js"),
			"/worker/src/core.js": join(packageDirectory, "src", "core.js"),
			"/worker/src/sync.js": join(packageDirectory, "src", "sync.js"),
			"/worker/src/serialize.js": join(packageDirectory, "src", "serialize.js"),
			"/utils/uuid.js": resolve(packageDirectory, "node_modules/@cocreate/utils/src/modules/id/uuid.js")
		};
		const filename = sourceFiles[pathname];
		if (!filename) return send(response, 404, "text/plain", "not found", headers);

		let source = readFileSync(filename, "utf8");
		if (pathname === "/worker/src/client.js" || pathname === "/worker/src/core.js") {
			// Native module Workers do not resolve this package's bare dependency without a bundler.
			// Route it to the workspace Utils source without changing the Worker files.
			source = source.replaceAll('"@cocreate/utils"', '"/utils/uuid.js"');
		}
		return send(response, 200, "text/javascript", source, headers);
	}).listen(0, "127.0.0.1");

	try {
		await onceListening(server);
		const url = `http://127.0.0.1:${server.address().port}/fixture.html`;
		const browser = await playwright.chromium.launch({
			headless: true,
			executablePath: chromium,
			args: ["--no-sandbox"]
		});
		try {
			const page = await browser.newPage();
			await page.goto(url, { waitUntil: "load" });
			await page.waitForFunction(() => document.documentElement.dataset.syncFixture != null, null, { timeout: 30000 });
			const status = await page.locator("html").getAttribute("data-sync-fixture");
			const details = await page.locator("#result").textContent();
			assert.equal(status, "pass", `browser fixture failed:\n${details}`);
		} finally {
			await browser.close();
		}
	} finally {
		server.close();
	}
});

function send(response, status, type, body, headers) {
	response.writeHead(status, { ...headers, "Content-Type": `${type}; charset=utf-8` });
	response.end(body);
}

function onceListening(server) {
	return new Promise((resolve, reject) => {
		server.once("listening", resolve);
		server.once("error", reject);
	});
}

function findChromium() {
	if (process.env.CHROMIUM_BIN) {
		accessSync(process.env.CHROMIUM_BIN, constants.X_OK);
		return process.env.CHROMIUM_BIN;
	}
	const candidates = ["chromium", "chromium-browser", "google-chrome", "google-chrome-stable", "chrome"];
	for (const directory of (process.env.PATH || "").split(delimiter)) {
		for (const candidate of candidates) {
			const executable = join(directory, candidate);
			try {
				accessSync(executable, constants.X_OK);
				return executable;
			} catch {}
		}
	}
	return undefined;
}

async function loadPlaywright() {
	try {
		const moduleUrl = process.env.PLAYWRIGHT_MODULE
			? pathToFileURL(resolve(process.env.PLAYWRIGHT_MODULE)).href
			: "playwright";
		return await import(moduleUrl);
	} catch {
		return undefined;
	}
}
