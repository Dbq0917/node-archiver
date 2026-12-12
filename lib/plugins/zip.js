import engine from "zip-stream";
import { deflateRawSync } from "zlib";
import crc32 from "buffer-crc32";

const METHOD_STORED = 0;
const METHOD_DEFLATED = 8;
const MIN_VERSION_DEFLATE = 20;
const SLAB_SIZE = 512 * 1024;
const PAYLOAD_CHUNK = 1024;
const ZIP64_MAGIC = 0xffffffff;
const ZIP64_EXTRA_ID = 0x0001;
const VERSION_MADEBY = 45;

function growStorage(Storage, storage, minimum) {
  if (storage.length >= minimum) {
    return storage;
  }
  let length = storage.length || PAYLOAD_CHUNK;
  while (length < minimum) {
    length *= 2;
  }
  const grown = new Storage(length);
  grown.set(storage);
  return grown;
}

function writeShort(buffer, offset, value) {
  buffer.writeUInt16LE(value & 0xffff, offset);
}

function writeLong(buffer, offset, value) {
  buffer.writeUInt32LE((value & ZIP64_MAGIC) >>> 0, offset);
}

function writeEight(buffer, offset, value) {
  buffer.writeUInt32LE(value % 0x0100000000, offset);
  buffer.writeUInt32LE((value / 0x0100000000) | 0, offset + 4);
}

/**
 * ZipStream variant that knows the CRC32 and sizes of every entry before its
 * local file header is written, so headers always carry real values instead
 * of relying on trailing data descriptors. This keeps the output readable by
 * strictly sequential parsers and makes repeated runs byte-identical.
 *
 * @ignore
 */
class StreamingZipStream extends engine {
  constructor(options) {
    super(options);
    this._centralCount = 0;
    this._centralMinver = new Uint32Array(PAYLOAD_CHUNK);
    this._centralFlags = new Uint32Array(PAYLOAD_CHUNK);
    this._centralMethod = new Uint32Array(PAYLOAD_CHUNK);
    this._centralTime = new Uint32Array(PAYLOAD_CHUNK);
    this._centralCrc = new Uint32Array(PAYLOAD_CHUNK);
    this._centralInternal = new Uint32Array(PAYLOAD_CHUNK);
    this._centralExternal = new Uint32Array(PAYLOAD_CHUNK);
    this._centralPlatform = new Uint32Array(PAYLOAD_CHUNK);
    this._centralSize = new Float64Array(PAYLOAD_CHUNK);
    this._centralCompressedSize = new Float64Array(PAYLOAD_CHUNK);
    this._centralOffset = new Float64Array(PAYLOAD_CHUNK);
    this._centralNames = [];
    this._centralComments = [];
    this._centralExtras = [];
    this._headerSlabs = [];
    this._headerSlab = null;
    this._headerOffset = 0;
  }

  _normalizeEntry(ae) {
    if (ae.getMethod() === -1) {
      ae.setMethod(METHOD_DEFLATED);
    }
    if (ae.getMethod() === METHOD_DEFLATED) {
      ae.setVersionNeededToExtract(MIN_VERSION_DEFLATE);
    }
    if (ae.getTime() === -1) {
      ae.setTime(new Date(), this._archive.forceLocalTime);
    }
    ae._offsets = {
      file: 0,
      data: 0,
      contents: 0,
    };
  }

  _appendBuffer(ae, source, callback) {
    if (source.length === 0) {
      ae.setMethod(METHOD_STORED);
    }
    const method = ae.getMethod();
    if (method === METHOD_STORED) {
      ae.setSize(source.length);
      ae.setCompressedSize(source.length);
      ae.setCrc(crc32.unsigned(source));
      this._writeLocalFileHeader(ae);
      this._writePayload(ae, source, callback);
      return;
    }
    if (method !== METHOD_DEFLATED) {
      this._archive.processing = false;
      callback(new Error("compression method " + method + " not implemented"));
      return;
    }
    let payload = source;
    let size = 0;
    let crc = 0;
    if (this._preparedCrc !== undefined) {
      size = this._preparedSize;
      crc = this._preparedCrc;
      this._preparedCrc = undefined;
      this._preparedSize = undefined;
    } else {
      payload = deflateRawSync(source, this.options.zlib);
      size = source.length;
      crc = crc32.unsigned(source);
    }
    ae.setCrc(crc >>> 0);
    ae.setSize(size);
    ae.setCompressedSize(payload.length);
    this._writeLocalFileHeader(ae);
    this._writePayload(ae, payload, callback);
  }

  _writePayload(ae, payload, callback) {
    const flushed = payload.length === 0 || this.write(payload);
    if (flushed) {
      this._afterAppend(ae);
      callback(null, ae);
    } else {
      this.once("drain", () => {
        this._afterAppend(ae);
        callback(null, ae);
      });
    }
  }

  _writeLocalFileHeader(ae) {
    const gpb = ae.getGeneralPurposeBit();
    const method = ae.getMethod();
    let name = ae.getName();
    const extra = ae.getLocalFileDataExtra();
    if (ae.isZip64()) {
      gpb.useDataDescriptor(true);
      ae.setVersionNeededToExtract(45);
    }
    let flags = 0;
    if (gpb.usesDataDescriptor()) {
      flags |= 1 << 3;
    }
    if (gpb.usesEncryption()) {
      flags |= 1;
    }
    if (gpb.getNumberOfShannonFanoTrees() === 3) {
      flags |= 1 << 2;
    }
    if (gpb.usesStrongEncryption()) {
      flags |= 1 << 6;
    }
    if (gpb.usesUTF8ForNames()) {
      flags |= 1 << 11;
    }

    ae._offsets.file = this.offset;
    const nameLength = Buffer.byteLength(name);
    const header = this._allocateHeader(30 + nameLength + extra.length);
    writeLong(header, 0, 0x04034b50);
    writeShort(header, 4, ae.getVersionNeededToExtract());
    writeShort(header, 6, flags);
    writeShort(header, 8, method);
    writeLong(header, 10, ae.getTimeDos());
    if (!gpb.usesDataDescriptor()) {
      writeLong(header, 14, ae.getCrc());
      writeLong(header, 18, ae.getCompressedSize());
      writeLong(header, 22, ae.getSize());
    }
    writeShort(header, 26, nameLength);
    writeShort(header, 28, extra.length);
    header.write(name, 30, "utf8");
    extra.copy(header, 30 + nameLength);
    ae._offsets.data = this.offset + 14;
    ae._offsets.contents = this.offset + header.length;
    this.write(header);
  }

  _afterAppend(ae) {
    const gpb = ae.getGeneralPurposeBit();
    if (gpb.usesDataDescriptor()) {
      this._writeDataDescriptor(ae);
    }
    const index = this._centralCount++;
    const minimum = index + 1;
    this._centralMinver = growStorage(
      Uint32Array,
      this._centralMinver,
      minimum,
    );
    this._centralFlags = growStorage(Uint32Array, this._centralFlags, minimum);
    this._centralMethod = growStorage(
      Uint32Array,
      this._centralMethod,
      minimum,
    );
    this._centralTime = growStorage(Uint32Array, this._centralTime, minimum);
    this._centralCrc = growStorage(Uint32Array, this._centralCrc, minimum);
    this._centralInternal = growStorage(
      Uint32Array,
      this._centralInternal,
      minimum,
    );
    this._centralExternal = growStorage(
      Uint32Array,
      this._centralExternal,
      minimum,
    );
    this._centralPlatform = growStorage(
      Uint32Array,
      this._centralPlatform,
      minimum,
    );
    this._centralSize = growStorage(Float64Array, this._centralSize, minimum);
    this._centralCompressedSize = growStorage(
      Float64Array,
      this._centralCompressedSize,
      minimum,
    );
    this._centralOffset = growStorage(
      Float64Array,
      this._centralOffset,
      minimum,
    );
    this._centralMinver[index] = ae.getVersionNeededToExtract();
    this._centralFlags[index] = gpb.encode().readUInt16LE(0);
    this._centralMethod[index] = ae.getMethod();
    this._centralTime[index] = ae.getTimeDos();
    this._centralCrc[index] = ae.getCrc();
    this._centralInternal[index] = ae.getInternalAttributes();
    this._centralExternal[index] = ae.getExternalAttributes();
    this._centralPlatform[index] = ae.getPlatform();
    this._centralSize[index] = ae.getSize();
    this._centralCompressedSize[index] = ae.getCompressedSize();
    this._centralOffset[index] = ae._offsets.file;
    this._centralNames[index] = ae.getName();
    this._centralComments[index] = ae.getComment();
    this._centralExtras[index] = ae.getCentralDirectoryExtra();
    this._entries.push(index);
    this._archive.processing = false;
    this._entry = null;
    if (this._archive.finish && !this._archive.finished) {
      this._finish();
    }
  }

  _allocateHeader(length) {
    if (length >= SLAB_SIZE) {
      return Buffer.allocUnsafeSlow(length);
    }
    if (!this._headerSlab || this._headerOffset + length > SLAB_SIZE) {
      this._headerSlab = Buffer.allocUnsafeSlow(SLAB_SIZE);
      this._headerSlabs.push(this._headerSlab);
      this._headerOffset = 0;
    }
    const start = this._headerOffset;
    this._headerOffset += length;
    return this._headerSlab.subarray(start, this._headerOffset);
  }

  _writeCentralFileHeader(index) {
    let size = this._centralSize[index];
    let compressedSize = this._centralCompressedSize[index];
    let fileOffset = this._centralOffset[index];
    const minver = this._centralMinver[index];
    const flags = this._centralFlags[index];
    const method = this._centralMethod[index];
    const time = this._centralTime[index];
    const crc = this._centralCrc[index];
    const platform = this._centralPlatform[index];
    const internal = this._centralInternal[index];
    const external = this._centralExternal[index];
    let name = this._centralNames[index];
    let comment = this._centralComments[index];
    let extra = this._centralExtras[index];
    let versionNeeded = minver;

    if (
      size > ZIP64_MAGIC ||
      compressedSize > ZIP64_MAGIC ||
      fileOffset > ZIP64_MAGIC
    ) {
      versionNeeded = 45;
      const zip64Extra = Buffer.allocUnsafe(28);
      writeShort(zip64Extra, 0, ZIP64_EXTRA_ID);
      writeShort(zip64Extra, 2, 24);
      writeEight(zip64Extra, 4, size);
      writeEight(zip64Extra, 12, compressedSize);
      writeEight(zip64Extra, 20, fileOffset);
      extra = zip64Extra;
      size = ZIP64_MAGIC;
      compressedSize = ZIP64_MAGIC;
      fileOffset = ZIP64_MAGIC;
    }

    const nameLength = Buffer.byteLength(name);
    const commentLength = Buffer.byteLength(comment);
    const header = this._allocateHeader(
      46 + nameLength + extra.length + commentLength,
    );
    writeLong(header, 0, 0x02014b50);
    writeShort(header, 4, (platform << 8) | VERSION_MADEBY);
    writeShort(header, 6, versionNeeded);
    writeShort(header, 8, flags);
    writeShort(header, 10, method);
    writeLong(header, 12, time);
    writeLong(header, 16, crc);
    writeLong(header, 20, compressedSize);
    writeLong(header, 24, size);
    writeShort(header, 28, nameLength);
    writeShort(header, 30, extra.length);
    writeShort(header, 32, commentLength);
    writeShort(header, 34, 0);
    writeShort(header, 36, internal);
    writeLong(header, 38, external);
    writeLong(header, 42, fileOffset);
    header.write(name, 46, "utf8");
    extra.copy(header, 46 + nameLength);
    header.write(comment, 46 + nameLength + extra.length, "utf8");
    this.write(header);
  }

  _writeCentralDirectoryEnd() {
    super._writeCentralDirectoryEnd();
    this._headerSlabs.length = 0;
    this._headerSlab = null;
    this._entries.length = 0;
    this._centralNames.length = 0;
    this._centralComments.length = 0;
    this._centralExtras.length = 0;
    this._centralMinver = new Uint32Array(0);
    this._centralFlags = new Uint32Array(0);
    this._centralMethod = new Uint32Array(0);
    this._centralTime = new Uint32Array(0);
    this._centralCrc = new Uint32Array(0);
    this._centralInternal = new Uint32Array(0);
    this._centralExternal = new Uint32Array(0);
    this._centralPlatform = new Uint32Array(0);
    this._centralSize = new Float64Array(0);
    this._centralCompressedSize = new Float64Array(0);
    this._centralOffset = new Float64Array(0);
  }

  _appendStream(ae, source, callback) {
    const chunks = [];
    let settled = false;
    source.on("data", function (chunk) {
      chunks.push(chunk);
    });
    source.once("error", (err) => {
      if (settled) {
        return;
      }
      settled = true;
      this._archive.processing = false;
      callback(err);
    });
    source.once("end", () => {
      if (settled) {
        return;
      }
      settled = true;
      this._appendBuffer(ae, Buffer.concat(chunks), callback);
    });
  }
}

/**
 * ZIP Format Plugin
 *
 * @module plugins/zip
 * @license [MIT]{@link https://github.com/archiverjs/node-archiver/blob/master/LICENSE}
 * @copyright (c) 2012-2014 Chris Talkington, contributors.
 */
export default class Zip {
  /**
   * @constructor
   * @param {ZipOptions} [options]
   * @param {String} [options.comment] Sets the zip archive comment.
   * @param {Boolean} [options.forceLocalTime=false] Forces the archive to contain local file times instead of UTC.
   * @param {Boolean} [options.forceZip64=false] Forces the archive to contain ZIP64 headers.
   * @param {Boolean} [options.namePrependSlash=false] Prepends a forward slash to archive file paths.
   * @param {Boolean} [options.store=false] Sets the compression method to STORE.
   * @param {Object} [options.zlib] Passed to [zlib]{@link https://nodejs.org/api/zlib.html#zlib_class_options}
   */
  constructor(options) {
    options = this.options = {
      comment: "",
      forceUTC: false,
      namePrependSlash: false,
      store: false,
      ...options,
    };
    options.zlib = { ...options.zlib };
    if (typeof options.zlib.level !== "number") {
      options.zlib.level = 6;
    }
    if (typeof options.zlib.memLevel !== "number") {
      options.zlib.memLevel = 4;
    }
    this.engine = new StreamingZipStream(options);
    this._payloadSlabs = [];
    this._payloadSlab = null;
    this._payloadSlabOffset = 0;
    this._payloadCount = 0;
    this._payloadSlabIndexes = new Uint32Array(PAYLOAD_CHUNK);
    this._payloadOffsets = new Uint32Array(PAYLOAD_CHUNK);
    this._payloadLengths = new Uint32Array(PAYLOAD_CHUNK);
    this._payloadCrcs = new Uint32Array(PAYLOAD_CHUNK);
    this._payloadSizes = new Uint32Array(PAYLOAD_CHUNK);
  }
  /**
   * Prepares an input source before it is queued. Buffer sources for deflated
   * file entries are compressed immediately so the queue only retains the
   * (typically much smaller) compressed payload along with the values needed
   * to write a complete local file header later.
   *
   * @param  {(Buffer|Stream)} source
   * @param  {ZipEntryData} data
   * @return {(Buffer|Stream)}
   */
  prepare(source, data) {
    if (!Buffer.isBuffer(source) || source.length === 0) {
      return source;
    }
    if (data && typeof data.type === "string" && data.type !== "file") {
      return source;
    }
    const store =
      data && typeof data.store === "boolean" ? data.store : this.options.store;
    if (store) {
      return source;
    }
    const deflated = deflateRawSync(source, this.engine.options.zlib);
    // deflateRawSync hands out slices of a shared 64KB pool; keeping many of
    // them queued would pin whole pool arenas for a few live bytes each, so
    // the payload is packed into large dedicated slabs before it is stored
    // on the queue.
    return this._storePayload(deflated, crc32.unsigned(source), source.length);
  }
  /**
   * Copies a compressed payload into a large non-pooled slab and returns a
   * compact numeric token describing where it is stored.
   *
   * @private
   * @param  {Buffer} payload
   * @param  {Number} crc
   * @param  {Number} size
   * @return {Number}
   */
  _storePayload(payload, crc, size) {
    let slabIndex;
    let offset;
    if (payload.length >= SLAB_SIZE) {
      this._payloadSlabs.push(payload);
      slabIndex = this._payloadSlabs.length - 1;
      offset = 0;
    } else {
      if (
        !this._payloadSlab ||
        this._payloadSlabOffset + payload.length > SLAB_SIZE
      ) {
        this._payloadSlab = Buffer.allocUnsafeSlow(SLAB_SIZE);
        this._payloadSlabs.push(this._payloadSlab);
        this._payloadSlabOffset = 0;
      }
      slabIndex = this._payloadSlabs.length - 1;
      offset = this._payloadSlabOffset;
      payload.copy(this._payloadSlab, offset);
      this._payloadSlabOffset += payload.length;
    }
    const token = this._payloadCount++;
    const minimum = token + 1;
    this._payloadSlabIndexes = growStorage(
      Uint32Array,
      this._payloadSlabIndexes,
      minimum,
    );
    this._payloadOffsets = growStorage(
      Uint32Array,
      this._payloadOffsets,
      minimum,
    );
    this._payloadLengths = growStorage(
      Uint32Array,
      this._payloadLengths,
      minimum,
    );
    this._payloadCrcs = growStorage(Uint32Array, this._payloadCrcs, minimum);
    this._payloadSizes = growStorage(Uint32Array, this._payloadSizes, minimum);
    this._payloadSlabIndexes[token] = slabIndex;
    this._payloadOffsets[token] = offset;
    this._payloadLengths[token] = payload.length;
    this._payloadCrcs[token] = crc;
    this._payloadSizes[token] = size;
    return token;
  }
  /**
   * @param  {(Buffer|Stream)} source
   * @param  {ZipEntryData} data
   * @param  {String} data.name Sets the entry name including internal path.
   * @param  {(String|Date)} [data.date=NOW()] Sets the entry date.
   * @param  {Number} [data.mode=D:0755/F:0644] Sets the entry permissions.
   * @param  {String} [data.prefix] Sets a path prefix for the entry name. Useful
   * when working with methods like `directory` or `glob`.
   * @param  {fs.Stats} [data.stats] Sets the fs stat data for this entry allowing
   * for reduction of fs stat calls when stat data is already known.
   * @param  {Boolean} [data.store=ZipOptions.store] Sets the compression method to STORE.
   * @param  {Function} callback
   * @return void
   */
  append(source, data, callback) {
    if (typeof source === "number") {
      const token = source;
      const slab = this._payloadSlabs[this._payloadSlabIndexes[token]];
      const start = this._payloadOffsets[token];
      const end = start + this._payloadLengths[token];
      source = slab.subarray(start, end);
      this.engine._preparedCrc = this._payloadCrcs[token];
      this.engine._preparedSize = this._payloadSizes[token];
    }
    this.engine.entry(source, data, callback);
  }
  /**
   * @return void
   */
  finalize() {
    this._payloadSlabs.length = 0;
    this._payloadSlab = null;
    this.engine.finalize();
  }
  /**
   * @return this.engine
   */
  on() {
    return this.engine.on.apply(this.engine, arguments);
  }
  /**
   * @return this.engine
   */
  pipe() {
    return this.engine.pipe.apply(this.engine, arguments);
  }
  /**
   * @return this.engine
   */
  unpipe() {
    return this.engine.unpipe.apply(this.engine, arguments);
  }
}
