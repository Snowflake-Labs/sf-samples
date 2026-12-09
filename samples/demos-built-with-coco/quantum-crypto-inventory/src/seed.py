"""Synthetic crypto usage findings for the quantum-risk inventory demo (deterministic)."""
import random

FAMILIES = {
 "RSA": ["ssl_ciphers ECDHE-RSA-AES256-GCM-SHA384; ssl_certificate rsa2048.pem",
         "openssl genrsa -out signing.key 3072",
         "jwt.encode(payload, key, algorithm='RS256')",
         "ssh-keygen -t rsa -b 4096 -f deploy_key",
         "KeyPairGenerator.getInstance(\"RSA\").initialize(2048)",
         "gpg --full-gen-key  # key type: RSA and RSA, 4096 bits",
         "rsa_public_key = MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA...",
         "from cryptography.hazmat.primitives.asymmetric import rsa; rsa.generate_private_key(65537, 2048)"],
 "ECC": ["ssh-keygen -t ed25519 -C ops@corp",
         "jwt.sign(claims, privKey, { algorithm: 'ES256' })",
         "ssl_ecdh_curve prime256v1; ssl_certificate ecdsa-p256.pem",
         "elliptic.P384() used for ECDH key agreement with partner gateway",
         "curve25519 x25519 key exchange in the mobile sync protocol",
         "KeyPairGenerator.getInstance(\"EC\").initialize(new ECGenParameterSpec(\"secp256r1\"))",
         "cosign sign --key ecdsa-p256.key registry/app:1.4",
         "nacl.signing.SigningKey.generate()  # Ed25519 release signatures"],
 "POST_QUANTUM": ["ssl_ecdh_curve X25519MLKEM768:X25519  # hybrid PQ key exchange",
         "oqs.KeyEncapsulation('ML-KEM-768').generate_keypair()",
         "signature scheme: ML-DSA-65 for firmware images",
         "Kyber768 hybrid handshake enabled in internal service mesh",
         "SLH-DSA-SHA2-128s used to sign long-lived root manifests",
         "openssl genpkey -algorithm mldsa44 -out pq_sign.key"],
 "SYMMETRIC": ["ENCRYPT_RAW(data, key, iv, 'AES-GCM') for backup blobs",
         "cipher = AES.new(key, AES.MODE_GCM)  # 256-bit data key",
         "ChaCha20-Poly1305 for local cache encryption",
         "HMAC-SHA256 webhook signature verification",
         "object storage server-side encryption: AES256",
         "sha256sum release.tar.gz > checksums.txt"],
}
SYSTEMS = ["payments-api","customer-portal","hr-records","data-backups","partner-sftp","mobile-sync",
           "release-pipeline","iot-firmware","analytics-export","identity-sso","legal-archive","support-chat"]
DATA = {"payments-api":("cardholder",7),"customer-portal":("pii",10),"hr-records":("pii",25),"data-backups":("mixed",15),
        "partner-sftp":("contracts",10),"mobile-sync":("pii",5),"release-pipeline":("code-signing",3),
        "iot-firmware":("code-signing",12),"analytics-export":("aggregates",2),"identity-sso":("credentials",1),
        "legal-archive":("legal",30),"support-chat":("pii",3)}
MIGR = {"RSA":3,"ECC":3,"POST_QUANTUM":0,"SYMMETRIC":1}

def findings(n=48, seed=7):
    rnd = random.Random(seed); out=[]
    fams = (["RSA"]*16+["ECC"]*14+["POST_QUANTUM"]*8+["SYMMETRIC"]*10)[:n]
    for i,f in enumerate(fams,1):
        s = SYSTEMS[(i*5) % len(SYSTEMS)]; dc, life = DATA[s]
        snip = FAMILIES[f][i % len(FAMILIES[f])]
        out.append(dict(finding_id=i, system_name=s, source_path=f"{s}/{['nginx.conf','auth.py','deploy.sh','Crypto.java','sign.js'][i%5]}",
                        snippet=snip, data_class=dc, data_shelf_life_years=life,
                        migration_years=MIGR[f]+rnd.choice([0,1]), expected_family=f))
    return out

def sql_values():
    q=lambda v: "'"+str(v).replace("'","''")+"'"
    rows=[f"({r['finding_id']},{q(r['system_name'])},{q(r['source_path'])},{q(r['snippet'])},{q(r['data_class'])},{r['data_shelf_life_years']},{r['migration_years']},{q(r['expected_family'])})" for r in findings()]
    return ",\n".join(rows)

if __name__=="__main__":
    print(sql_values())
