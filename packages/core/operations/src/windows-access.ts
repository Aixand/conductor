import { execFileSync } from "node:child_process";
import { lstatSync } from "node:fs";
import { isAbsolute, join } from "node:path";

const checkAccess = Buffer.from(
  `
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$path = [Text.Encoding]::Unicode.GetString([Convert]::FromBase64String([Console]::ReadLine()))
$files = [Console]::ReadLine().Split(',')
$identity = [Security.Principal.WindowsIdentity]::GetCurrent()
$user = $identity.User.Value
$administrators = 'S-1-5-32-544'
$trusted = @($user, 'S-1-5-18', $administrators)
$ancestorOwners = $trusted + 'S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464'

function Test-Access($item, [bool]$directory, [bool]$ancestor) {
  $attributes = [IO.File]::GetAttributes($item.FullName)
  if (($attributes -band [IO.FileAttributes]::ReparsePoint) -or
      ([bool]($attributes -band [IO.FileAttributes]::Directory) -ne $directory)) {
    throw 'State paths must be regular directories and files.'
  }
  $acl = [Security.AccessControl.RawSecurityDescriptor]::new(
    $item.GetAccessControl().GetSecurityDescriptorBinaryForm(), 0)
  # Elevated tokens can assign Administrators as the default owner.
  $adminOwned = $acl.Owner.Value -eq $administrators -and $identity.Owner.Value -eq $administrators
  if (!$acl.DiscretionaryAcl -or
      ($ancestor -and $acl.Owner.Value -notin $ancestorOwners) -or
      (!$ancestor -and !$adminOwned -and $acl.Owner.Value -ne $user)) {
    throw 'State paths must have a trusted owner and a discretionary access control list.'
  }
  $userAccess = $false
  foreach ($ace in $acl.DiscretionaryAcl) {
    if ($ace.AceType -eq 'AccessDenied') { continue }
    if ($ace.AceType -ne 'AccessAllowed') { throw 'Unsupported state path access entry.' }
    $inheritOnly = ([int]$ace.AceFlags -band 8) -ne 0
    if ($ace.SecurityIdentifier.Value -eq $user -and !$inheritOnly) { $userAccess = $true }
    if ($ace.SecurityIdentifier.Value -in $trusted) { continue }
    # An ancestor must prevent untrusted replacement of the next path component.
    # Inherit-only entries apply to descendants, whose effective ACLs are checked separately.
    # The mask covers generic write/all, delete, change permissions/owner, and delete child.
    if ($ancestor -and ($inheritOnly -or (($ace.AccessMask -band 0x500D0040) -eq 0))) { continue }
    throw 'State paths must prevent access from other local users.'
  }
  if (!$ancestor -and $adminOwned -and !$userAccess) {
    throw 'Administrators-owned paths must grant access to the current user.'
  }
}

$directory = [IO.DirectoryInfo]::new($path)
Test-Access $directory $true $false
for ($parent = $directory.Parent; $parent; $parent = $parent.Parent) {
  Test-Access $parent $true $true
}
foreach ($filename in $files) {
  $file = [IO.FileInfo]::new([IO.Path]::Combine($directory.FullName, $filename))
  try { [void][IO.File]::GetAttributes($file.FullName) }
  catch [IO.FileNotFoundException] { continue }
  Test-Access $file $false $false
}
exit 0
`,
  "utf16le",
).toString("base64");

export function verifyWindowsPrivateFiles(
  directory: string,
  files: readonly string[],
  { allowMissing = false, label = "descriptor" } = {},
) {
  if (files.some((file) => !/^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(file)))
    throw new Error("Use local Windows filenames.");
  const systemRoot = process.env.SystemRoot;
  if (!systemRoot || !isAbsolute(systemRoot))
    throw new Error(
      `Windows system tools are required to verify ${label} access.`,
    );
  const powershell = join(
    systemRoot,
    "System32",
    "WindowsPowerShell",
    "v1.0",
    "powershell.exe",
  );
  try {
    execFileSync(
      powershell,
      [
        "-NoLogo",
        "-NoProfile",
        "-NonInteractive",
        "-EncodedCommand",
        checkAccess,
      ],
      {
        input: `${Buffer.from(directory, "utf16le").toString("base64")}\n${files.join(",")}\n`,
        stdio: ["pipe", "pipe", "pipe"],
        timeout: 10_000,
        windowsHide: true,
      },
    );
  } catch {
    throw new Error(`Use a private Windows ${label} owned by the local user.`);
  }
  for (const file of files) {
    const stat = lstatSync(join(directory, file), { throwIfNoEntry: false });
    if (
      (!stat && !allowMissing) ||
      (stat && (!stat.isFile() || stat.nlink !== 1))
    )
      throw new Error(`Use regular Windows ${label} files with a single link.`);
  }
}

export function verifyWindowsJournalAccess(
  directory: string,
  filename: string,
) {
  const files = [
    filename,
    ...["-wal", "-shm", "-journal"].map((suffix) => filename + suffix),
  ];
  verifyWindowsPrivateFiles(directory, files, {
    allowMissing: true,
    label: "journal",
  });
}
