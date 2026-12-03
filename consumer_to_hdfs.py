
import json
import hashlib

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from hdfs import InsecureClient

# 1. Koneksi ke HDFS
hdfs_client = InsecureClient(
    'http://localhost:9870',
    user='root'
)

# 2. Pastikan folder tersedia
hdfs_client.makedirs('/data/cuaca')
hdfs_client.makedirs('/data/udara')

# 3. Koneksi Kafka Consumer
consumer = KafkaConsumer(
    'data-cuaca',
    'data-kualitas-udara',
    bootstrap_servers=['localhost:9092'],
    group_id='hdfs-consumer-group',
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print("Kafka Consumer aktif. Menunggu data...")

try:
    for message in consumer:
        topic = message.topic
        data = message.value

        # 4. Tentukan folder tujuan
        if topic == 'data-cuaca':
            folder = '/data/cuaca'
            prefix = 'cuaca'

        elif topic == 'data-kualitas-udara':
            folder = '/data/udara'
            prefix = 'udara'

        else:
            continue

        # 5. Buat identitas unik berdasarkan isi pesan
        isi = json.dumps(
            data,
            sort_keys=True,
            ensure_ascii=False
        )

        identitas = hashlib.sha256(
            (topic + isi).encode('utf-8')
        ).hexdigest()

        filename = f'{prefix}_{identitas}.json'
        hdfs_path = f'{folder}/{filename}'

        # 6. Periksa apakah data sudah tersimpan
        file_sudah_ada = hdfs_client.status(
            hdfs_path,
            strict=False
        ) is not None

        if file_sudah_ada:
            print(f"[DUPLIKAT] Data sudah ada: {filename}")

        else:
            with hdfs_client.write(
                hdfs_path,
                encoding='utf-8',
                overwrite=False
            ) as writer:
                json.dump(
                    data,
                    writer,
                    ensure_ascii=False
                )

            print(f"[TERSIMPAN] {hdfs_path}")

        # 7. Commit offset setelah proses berhasil
        partition = TopicPartition(
            topic,
            message.partition
        )

        offsets = {
            partition: OffsetAndMetadata(
                message.offset + 1,
                None
            )
        }

        consumer.commit(offsets=offsets)

except KeyboardInterrupt:
    print("\nConsumer dihentikan sementara.")

finally:
    consumer.close()
    print("Koneksi Consumer ditutup.")
