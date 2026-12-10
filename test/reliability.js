import { assert } from "chai";
import { PassThrough, Readable, Writable } from "readable-stream";
import yauzl from "yauzl";
import { ZipArchive } from "../index.js";

function collectOutput() {
  const chunks = [];
  const output = new Writable({
    write(chunk, encoding, callback) {
      chunks.push(Buffer.from(chunk));
      callback();
    },
  });
  return {
    chunks,
    output,
    buffer() {
      return Buffer.concat(chunks);
    },
  };
}

function readZip(buffer) {
  return new Promise((resolve, reject) => {
    yauzl.fromBuffer(buffer, { lazyEntries: true }, (err, zip) => {
      if (err) {
        reject(err);
        return;
      }
      const entries = [];
      zip.on("entry", (entry) => {
        zip.openReadStream(entry, (streamError, stream) => {
          if (streamError) {
            reject(streamError);
            return;
          }
          const chunks = [];
          stream.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
          stream.on("end", () => {
            entries.push({
              name: entry.fileName,
              data: Buffer.concat(chunks).toString(),
            });
            zip.readEntry();
          });
        });
      });
      zip.on("end", () => resolve(entries));
      zip.on("error", reject);
      zip.readEntry();
    });
  });
}

describe("reliability", function () {
  it("fails immediately when a source file is missing", async function () {
    const archive = new ZipArchive();
    const collected = collectOutput();
    const errors = [];
    archive.on("error", (err) => errors.push(err));
    archive.pipe(collected.output);
    archive.file("test/fixtures/this-file-does-not-exist.txt");

    let finalizeError;
    try {
      await archive.finalize();
    } catch (err) {
      finalizeError = err;
    }

    assert.isDefined(finalizeError);
    assert.equal(finalizeError.code, "ENOENT");
    assert.lengthOf(errors, 1);
  });

  it("keeps duplicate entry names as separate, uniquely named entries", async function () {
    const archive = new ZipArchive();
    const collected = collectOutput();
    const warnings = [];
    archive.on("warning", (err) => warnings.push(err));
    archive.pipe(collected.output);
    archive
      .append("first", { name: "same.txt" })
      .append("second", { name: "same.txt" })
      .append("third", { name: "same.txt" });

    await archive.finalize();
    const entries = await readZip(collected.buffer());

    assert.lengthOf(entries, 3);
    assert.sameMembers(
      entries.map((entry) => entry.name),
      ["same.txt", "same (1).txt", "same (2).txt"],
    );
    assert.sameMembers(
      entries.map((entry) => entry.data),
      ["first", "second", "third"],
    );
    assert.lengthOf(warnings, 2);
    warnings.forEach((warning) => assert.equal(warning.code, "DUPLICATEENTRY"));
  });

  it("rejects promptly when an entry stream fails midway", async function () {
    const archive = new ZipArchive();
    const collected = collectOutput();
    archive.on("error", () => {});
    archive.pipe(collected.output);
    const source = new PassThrough();
    archive.append(source, { name: "broken.txt" });
    source.write(Buffer.alloc(1024));
    setTimeout(() => source.destroy(new Error("source broke")), 10);

    const started = Date.now();
    let finalizeError;
    try {
      await archive.finalize();
    } catch (err) {
      finalizeError = err;
    }

    assert.isDefined(finalizeError);
    assert.equal(finalizeError.message, "source broke");
    assert.isBelow(Date.now() - started, 1000);
    assert.notInclude(collected.buffer().toString("hex"), "504b0506");
  });

  it("rejects a stream that ends before its expected size", async function () {
    const archive = new ZipArchive();
    const collected = collectOutput();
    archive.on("error", () => {});
    archive.pipe(collected.output);
    archive.append(Readable.from([Buffer.from("short")]), {
      name: "short.txt",
      stats: { size: 100 },
    });

    let finalizeError;
    try {
      await archive.finalize();
    } catch (err) {
      finalizeError = err;
    }

    assert.isDefined(finalizeError);
    assert.equal(finalizeError.code, "ENTRYSTREAMINCOMPLETE");
  });

  it("does not silently omit an entry appended after finalize", async function () {
    const archive = new ZipArchive();
    const collected = collectOutput();
    archive.on("error", () => {});
    archive.pipe(collected.output);
    archive.append("first", { name: "first.txt" });
    const finalized = archive.finalize();
    archive.append("late", { name: "late.txt" });

    let finalizeError;
    try {
      await finalized;
    } catch (err) {
      finalizeError = err;
    }

    assert.isDefined(finalizeError);
    assert.equal(finalizeError.code, "QUEUECLOSED");
  });
});
