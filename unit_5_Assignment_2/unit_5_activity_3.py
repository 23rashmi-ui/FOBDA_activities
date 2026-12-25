import os

os.environ["PYSPARK_PYTHON"] = "/home/hduser/pyspark_env/bin/python"
os.environ["PYSPARK_DRIVER_PYTHON"] = "/home/hduser/pyspark_env/bin/python"

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("BigDataSecurity") \
    .master("local[*]") \
    .config("spark.eventLog.enabled", "false") \
    .config("spark.pyspark.python", "/home/hduser/pyspark_env/bin/python") \
    .getOrCreate()

print("Spark Session Created Successfully!")

data = [
    (101, "Rahul", 85, "CS"),
    (102, "Priya", 90, "IT"),
    (103, "Amit", 78, "CS"),
    (104, "Sneha", 92, "IT"),
    (105, "Ravi", 88, "CS")
]

columns = ["Student_ID", "Name", "Marks", "Department"]
df = spark.createDataFrame(data, columns)

df.show()

print("PySpark is working successfully!")


import os

output_path = "/home/hduser/output/student_data"

# Create output directory's parent
os.makedirs("/home/hduser/output", exist_ok=True)

# Save CSV file
df.coalesce(1) \
    .write \
    .mode("overwrite") \
    .option("header", "true") \
    .option("encoding", "UTF-8") \
    .csv(output_path)

print("CSV file saved successfully!")

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
import os

# Generate AES-256 key
key = AESGCM.generate_key(bit_length=256)

# Save key separately
with open("keys/encryption.key", "wb") as f:
    f.write(key)

# Initialize AES
aes = AESGCM(key)

# Sample sensitive data
data = b"Student Name: Rahul, Marks: 85"

# Generate nonce
nonce = os.urandom(12)

# Encrypt data
encrypted_data = aes.encrypt(nonce, data, None)

# Save encrypted data
with open("output/encrypted_data.bin", "wb") as f:
    f.write(nonce + encrypted_data)

print("Original Data:", data)
print("Encrypted Data:", encrypted_data.hex())
print("AES-256 Encryption Successful!")

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

# Load encryption key
with open("keys/encryption.key", "rb") as f:
    key = f.read()

# Load encrypted data
with open("output/encrypted_data.bin", "rb") as f:
    encrypted_data = f.read()

# Extract nonce
nonce = encrypted_data[:12]
ciphertext = encrypted_data[12:]

# Decrypt
aes = AESGCM(key)

try:
    decrypted_data = aes.decrypt(nonce, ciphertext, None)

    print("Decrypted Data:", decrypted_data.decode())
    print("Authorized Access Successful!")

except Exception:
    print("Access Denied! Decryption Failed.")

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

# Generate an incorrect key
wrong_key = AESGCM.generate_key(bit_length=256)
wrong_aesgcm = AESGCM(wrong_key)

print("\n--- Unauthorized Decryption Test ---")

try:
    wrong_aesgcm.decrypt(nonce, encrypted_data, None)
    print("Unauthorized Decryption Successful!")
except Exception:
    print("Unauthorized Decryption Failed!")
    print("Access Denied: Incorrect Encryption Key.")    

import time
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

print("\n--- AES-256 Performance Testing ---")

# Create AESGCM object using your existing encryption key
performance_aesgcm = AESGCM(key)

# Create 1 MB test data
test_data = b"Student Data for Performance Testing " * 30000

iterations = 5

encryption_times = []
decryption_times = []

for i in range(iterations):

    # Generate a unique 12-byte nonce
    test_nonce = os.urandom(12)

    # Measure encryption time
    start = time.perf_counter()

    test_encrypted = performance_aesgcm.encrypt(
        test_nonce, test_data, None
    )

    end = time.perf_counter()
    encryption_times.append(end - start)

    # Measure decryption time
    start = time.perf_counter()

    test_decrypted = performance_aesgcm.decrypt(
        test_nonce, test_encrypted, None
    )

    end = time.perf_counter()
    decryption_times.append(end - start)

# Calculate averages
avg_encryption = sum(encryption_times) / iterations
avg_decryption = sum(decryption_times) / iterations

print("Data Size:", len(test_data), "bytes")
print("Iterations:", iterations)

print("Average Encryption Time:",
      round(avg_encryption, 6), "seconds")

print("Average Decryption Time:",
      round(avg_decryption, 6), "seconds")

print("Performance Testing Completed Successfully!")