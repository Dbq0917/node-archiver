import { createHash } from "crypto";
import { inflateRawSync } from "zlib";
import { writeFileSync } from "fs";
import { assert } from "chai";
import { mkdirp } from "mkdirp";
import crc32 from "buffer-crc32";
import { ZipArchive } from "../index.js";
import { binaryBuffer } from "./helpers/index.js";

var testDate = new Date("Jan 03 2013 14:26:38 GMT");

function collect(archive) {
  var chunks = [];
  var order = [];
  archive.on("data", function (chunk) {
    chunks.push(chunk);
  });
  archive.on("entry", function (data) {
    order.push(data.name);
  });
  return new Promise(function (resolve, reject) {
    archive.on("error", reject);
    archive.on("end", function () {
      resolve({ buffer: Buffer.concat(chunks), order: order });
    });
  });
}

describe("reproducibility", function () {
  this.timeout(20000);

  before(function () {
    mkdirp.sync("tmp/repro");
    for (var i = 0; i < 64; i++) {
      writeFileSync(
        "tmp/repro/file-" + String(i).padStart(3, "0") + ".txt",
        binaryBuffer(1024 + i),
      );
    }
  });

  it("preserves file() append order across runs", async function () {
    var digests = [];
    var orders = [];
    for (var run = 0; run < 2; run++) {
      var archive = new ZipArchive();
      var collected = collect(archive);
      for (var i = 0; i < 64; i++) {
        var name = "file-" + String(i).padStart(3, "0") + ".txt";
        archive.file("tmp/repro/" + name, {
          name: "files/" + name,
          date: testDate,
        });
      }
      archive.finalize();
      var result = await collected;
      digests.push(createHash("sha1").update(result.buffer).digest("hex"));
      orders.push(result.order);
    }
    assert.deepEqual(orders[0], orders[1]);
    assert.strictEqual(digests[0], digests[1]);
    assert.strictEqual(orders[0].length, 64);
    for (var j = 0; j < 64; j++) {
      assert.strictEqual(
        orders[0][j],
        "files/file-" + String(j).padStart(3, "0") + ".txt",
      );
    }
  });

  it("produces byte-identical output for repeated buffer batches", async function () {
    var digests = [];
    for (var run = 0; run < 2; run++) {
      var archive = new ZipArchive();
      var collected = collect(archive);
      for (var i = 0; i < 400; i++) {
        archive.append(binaryBuffer(2048), {
          name: "buffers/entry-" + String(i).padStart(3, "0") + ".bin",
          date: testDate,
        });
      }
      archive.finalize();
      var result = await collected;
      assert.strictEqual(result.order.length, 400);
      digests.push(createHash("sha1").update(result.buffer).digest("hex"));
    }
    assert.strictEqual(digests[0], digests[1]);
  });

  it("writes real crc32 and sizes in the first local file header", async function () {
    var payload = binaryBuffer(4096);
    var archive = new ZipArchive();
    var collected = collect(archive);
    archive.append(payload, { name: "first.bin", date: testDate });
    archive.append("second entry contents", {
      name: "second.txt",
      date: testDate,
    });
    archive.finalize();
    var result = await collected;
    var buf = result.buffer;

    assert.strictEqual(buf.readUInt32LE(0), 0x04034b50);
    assert.strictEqual(buf.readUInt16LE(6) & 0x08, 0);
    var crc = buf.readUInt32LE(14);
    var compressedSize = buf.readUInt32LE(18);
    var size = buf.readUInt32LE(22);
    assert.strictEqual(size, payload.length);
    assert.notStrictEqual(crc, 0);
    assert.notStrictEqual(compressedSize, 0);

    var nameLength = buf.readUInt16LE(26);
    var extraLength = buf.readUInt16LE(28);
    var dataStart = 30 + nameLength + extraLength;
    var inflated = inflateRawSync(
      buf.subarray(dataStart, dataStart + compressedSize),
    );
    assert.deepEqual(inflated, payload);
    assert.strictEqual(crc, crc32.unsigned(payload));
  });
});
