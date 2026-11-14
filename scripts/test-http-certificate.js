import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const password = "eventrelay-test-only";

export function createTestCertificate() {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "eventrelay-http-cert-"));
  const keystore = path.join(directory, "localhost.p12");
  const certificate = path.join(directory, "localhost-cert.pem");

  try {
    execFileSync("keytool", [
      "-genkeypair",
      "-alias", "localhost",
      "-keyalg", "RSA",
      "-keysize", "2048",
      "-validity", "2",
      "-dname", "CN=localhost",
      "-ext", "SAN=dns:localhost,ip:127.0.0.1",
      "-keystore", keystore,
      "-storetype", "PKCS12",
      "-storepass", password,
      "-keypass", password,
      "-noprompt",
    ], { stdio: "ignore" });

    execFileSync("keytool", [
      "-exportcert",
      "-alias", "localhost",
      "-keystore", keystore,
      "-storetype", "PKCS12",
      "-storepass", password,
      "-rfc",
      "-file", certificate,
    ], { stdio: "ignore" });

    return {
      pfx: fs.readFileSync(keystore),
      cert: fs.readFileSync(certificate),
      passphrase: password,
      cleanup() {
        fs.rmSync(directory, { recursive: true, force: true });
      },
    };
  } catch (error) {
    fs.rmSync(directory, { recursive: true, force: true });
    error.message = `Unable to generate the HTTPS test certificate with keytool: ${error.message}`;
    throw error;
  }
}
