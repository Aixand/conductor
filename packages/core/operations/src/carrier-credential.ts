import { closeSync, constants, fstatSync, openSync, readSync } from "node:fs";
import { basename, dirname, isAbsolute } from "node:path";
import { verifyWindowsPrivateFiles } from "./windows-access.js";

export function readPrivateCarrierCredential(file: string) {
  if (!isAbsolute(file))
    throw new Error("Use an absolute Carrier credential path.");
  const windows = process.platform === "win32";
  if (windows) verifyWindowsPrivateFiles(dirname(file), [basename(file)]);
  const fd = openSync(
    file,
    constants.O_RDONLY |
      (constants.O_NOFOLLOW ?? 0) |
      (constants.O_NONBLOCK ?? 0),
  );
  try {
    const stat = fstatSync(fd);
    if (
      !stat.isFile() ||
      (windows
        ? stat.nlink !== 1
        : stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0)
    )
      throw new Error("Carrier credentials require a private regular file.");
    const bytes = Buffer.alloc(16_385);
    const length = readSync(fd, bytes);
    if (length === bytes.length)
      throw new Error("The Carrier configuration is too large.");
    return bytes.subarray(0, length).toString("utf8");
  } finally {
    closeSync(fd);
  }
}
