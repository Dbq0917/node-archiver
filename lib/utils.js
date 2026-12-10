import normalizePath from "normalize-path";
import { PassThrough, Transform } from "readable-stream";
import { isStream } from "is-stream";
import { ArchiverError } from "./error.js";

export function collectStream(source, callback) {
  var collection = [];
  var size = 0;
  var ended = false;
  var finished = false;

  function done(err, buffer) {
    if (finished) {
      return;
    }
    finished = true;
    callback(err, buffer);
  }

  source.once("error", function (err) {
    done(err);
  });

  source.on("data", function (chunk) {
    collection.push(chunk);
    size += chunk.length;
  });

  source.once("end", function () {
    ended = true;
    var buf = Buffer.alloc(size);
    var offset = 0;

    collection.forEach(function (data) {
      data.copy(buf, offset);
      offset += data.length;
    });

    done(null, buf);
  });

  source.once("close", function () {
    if (!ended) {
      done(prematureCloseError());
    }
  });
}

export function streamHasEnded(source) {
  return (
    source.readableEnded === true ||
    (source._readableState && source._readableState.endEmitted === true)
  );
}

export function prematureCloseError(name) {
  return new ArchiverError(
    "ENTRYSTREAMCLOSED",
    name ? { name: name } : undefined,
  );
}

/**
 * Wraps a source stream so that a short read (or an early close) becomes a
 * stream error instead of a silently truncated archive entry.
 *
 * The wrapper is created when the entry is actually consumed, so files are not
 * opened or buffered ahead of time.
 */
export function createValidatedStream(source, expectedSize, name) {
  var read = 0;
  var sourceEnded = false;

  const validator = new Transform({
    transform(chunk, encoding, callback) {
      read += chunk.length;
      if (
        typeof expectedSize === "number" &&
        Number.isFinite(expectedSize) &&
        read > expectedSize
      ) {
        callback(
          new ArchiverError("ENTRYSTREAMINCOMPLETE", {
            name: name,
            expectedSize: expectedSize,
            actualSize: read,
          }),
        );
        return;
      }
      callback(null, chunk);
    },
    flush(callback) {
      if (
        typeof expectedSize === "number" &&
        Number.isFinite(expectedSize) &&
        read !== expectedSize
      ) {
        callback(
          new ArchiverError("ENTRYSTREAMINCOMPLETE", {
            name: name,
            expectedSize: expectedSize,
            actualSize: read,
          }),
        );
        return;
      }
      callback();
    },
  });

  source.once("end", function () {
    sourceEnded = true;
  });
  source.once("error", function (err) {
    validator.destroy(err);
  });
  source.once("close", function () {
    if (!sourceEnded) {
      validator.destroy(prematureCloseError(name));
    }
  });
  source.once("aborted", function () {
    validator.destroy(prematureCloseError(name));
  });

  source.pipe(validator);
  return validator;
}

export function addNameSuffix(name, index) {
  var suffix = " (" + index + ")";
  var trailingSlash = name.slice(-1) === "/";
  var body = trailingSlash ? name.slice(0, -1) : name;
  var lastSlash = body.lastIndexOf("/");
  var lastDot = body.lastIndexOf(".");

  if (lastDot > lastSlash + 1) {
    body = body.slice(0, lastDot) + suffix + body.slice(lastDot);
  } else {
    body += suffix;
  }

  return trailingSlash ? body + "/" : body;
}

export function dateify(dateish) {
  dateish = dateish || new Date();

  if (dateish instanceof Date) {
    dateish = dateish;
  } else if (typeof dateish === "string") {
    dateish = new Date(dateish);
  } else {
    dateish = new Date();
  }

  return dateish;
}

export function normalizeInputSource(source) {
  if (source === null) {
    return Buffer.alloc(0);
  } else if (typeof source === "string") {
    return Buffer.from(source);
  } else if (isStream(source)) {
    // Always pipe through a PassThrough stream to guarantee pausing the stream if it's already flowing,
    // since it will only be processed in a (distant) future iteration of the event loop, and will lose
    // data if already flowing now.
    return source.pipe(new PassThrough());
  }

  return source;
}

export function sanitizePath(filepath) {
  return normalizePath(filepath, false)
    .replace(/^\w+:/, "")
    .replace(/^(\.\.\/|\/)+/, "");
}

export function trailingSlashIt(str) {
  return str.slice(-1) !== "/" ? str + "/" : str;
}
