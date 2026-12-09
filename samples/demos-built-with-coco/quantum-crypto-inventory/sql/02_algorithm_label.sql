USE WAREHOUSE COCO_DEMOS_WH;
-- One INSERT...SELECT: AI_CLASSIFY labels each crypto snippet by algorithm family.
CREATE TABLE IF NOT EXISTS COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.ALGORITHM_LABEL (finding_id INT PRIMARY KEY, predicted_family STRING, labeled_at TIMESTAMP_LTZ);
INSERT INTO COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.ALGORITHM_LABEL
SELECT finding_id,
       AI_CLASSIFY(snippet, [
         {'label':'RSA','description':'RSA keys, certificates or signatures (RS256, genrsa, rsa2048)'},
         {'label':'ECC','description':'Elliptic-curve crypto: ECDSA, ECDH, Ed25519, X25519, P-256, ES256 (classical only)'},
         {'label':'POST_QUANTUM','description':'ML-KEM, ML-DSA, SLH-DSA, Kyber, or hybrid post-quantum key exchange'},
         {'label':'SYMMETRIC','description':'AES, ChaCha20, HMAC or hashes only; no public-key crypto'}],
         {'task_description':'Which public-key algorithm family does this crypto config or code line use? If it has both a PQ and classical part, choose POST_QUANTUM.'}
       ):labels[0]::STRING,
       CURRENT_TIMESTAMP()
FROM COCO_DEMOS.QUANTUM_CRYPTO_INVENTORY.CRYPTO_FINDING;
