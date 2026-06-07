import os
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.primitives import hashes, serialization

class CryptoManager:
    def __init__(self, node_id: int):
        self.node_id = node_id
        self.private_key_path = f"keys/node_{node_id}_priv.pem"
        self.public_key_dir = "keys/publics/"
        
        if not os.path.exists(self.private_key_path):
            self.generate_keypair()

    def generate_keypair(self):
        os.makedirs("keys/publics", exist_ok=True)
        private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        
        with open(self.private_key_path, "wb") as f:
            f.write(private_key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.PKCS8,
                encryption_algorithm=serialization.NoEncryption()
            ))
            
        public_key = private_key.public_key()
        with open(f"{self.public_key_dir}/node_{self.node_id}_pub.pem", "wb") as f:
            f.write(public_key.public_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PublicFormat.SubjectPublicKeyInfo
            ))

    def sign_message(self, message: str) -> bytes:
        with open(self.private_key_path, "rb") as f:
            private_key = serialization.load_pem_private_key(f.read(), password=None)
        return private_key.sign(
            message.encode(),
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.MAX_LENGTH),
            hashes.SHA256()
        )

    @staticmethod
    def verify_signature(sender_id: int, message: str, signature_bytes: bytes) -> bool:
        try:
            with open(f"keys/publics/node_{sender_id}_pub.pem", "rb") as f:
                public_key = serialization.load_pem_public_key(f.read())
            public_key.verify(
                signature_bytes,
                message.encode(),
                padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.MAX_LENGTH),
                hashes.SHA256()
            )
            return True
        except Exception:
            return False