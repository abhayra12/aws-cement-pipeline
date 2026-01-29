# Step 1: Setup Kafka on EC2 (Free Tier)
# =======================================

This guide walks through setting up a single-node Kafka cluster on AWS EC2 t2.micro
using Docker. This is a cost-effective solution for learning and development.

---

## 1.1 Launch EC2 Instance

### Via AWS Console:

1. Go to **EC2 Console** → **Launch Instance**
2. Configure:
   - **Name:** `kafka-cement-plant`
   - **AMI:** Amazon Linux 2023 AMI (Free Tier eligible)
   - **Instance type:** `t2.micro` (Free Tier - 1 vCPU, 1 GB RAM)
   - **Key pair:** Create new or use existing
   - **Network settings:**
     - Allow SSH (port 22) from your IP
     - Allow Custom TCP (port 9093) from your IP (Kafka external)
     - Allow Custom TCP (port 8080) from your IP (Kafka UI)
   - **Storage:** 20 GB gp3 (Free Tier allows 30 GB)
3. Click **Launch instance**

### Via CLI:
```bash
# Create security group
aws ec2 create-security-group \
    --group-name kafka-sg \
    --description "Security group for Kafka on EC2"

# Add inbound rules
aws ec2 authorize-security-group-ingress \
    --group-name kafka-sg \
    --protocol tcp --port 22 --cidr YOUR_IP/32

aws ec2 authorize-security-group-ingress \
    --group-name kafka-sg \
    --protocol tcp --port 9093 --cidr YOUR_IP/32

aws ec2 authorize-security-group-ingress \
    --group-name kafka-sg \
    --protocol tcp --port 8080 --cidr YOUR_IP/32

# Launch instance
aws ec2 run-instances \
    --image-id ami-0c02fb55956c7d316 \
    --instance-type t2.micro \
    --key-name your-key-pair \
    --security-groups kafka-sg \
    --block-device-mappings '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":20}}]' \
    --tag-specifications 'ResourceType=instance,Tags=[{Key=Name,Value=kafka-cement-plant}]'
```

---

## 1.2 Connect and Install Docker

### SSH into EC2:
```bash
ssh -i your-key.pem ec2-user@<EC2-PUBLIC-IP>
```

### Install Docker:
```bash
# Update system
sudo yum update -y

# Install Docker
sudo yum install -y docker

# Start Docker service
sudo systemctl start docker
sudo systemctl enable docker

# Add ec2-user to docker group (no sudo needed for docker commands)
sudo usermod -aG docker ec2-user

# Log out and back in for group changes to take effect
exit
```

### SSH back in and verify:
```bash
ssh -i your-key.pem ec2-user@<EC2-PUBLIC-IP>
docker --version
```

### Install Docker Compose:
```bash
# Download Docker Compose
sudo curl -L "https://github.com/docker/compose/releases/latest/download/docker-compose-$(uname -s)-$(uname -m)" -o /usr/local/bin/docker-compose

# Make executable
sudo chmod +x /usr/local/bin/docker-compose

# Verify
docker-compose --version
```

---

## 1.3 Setup Kafka with Docker Compose

### Create project directory:
```bash
mkdir -p ~/kafka-cement-plant
cd ~/kafka-cement-plant
```

### Create docker-compose.yml:
```bash
cat > docker-compose.yml << 'EOF'
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    container_name: zookeeper
    ports:
      - "2181:2181"
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    volumes:
      - zookeeper_data:/var/lib/zookeeper/data
    restart: unless-stopped
    healthcheck:
      test: echo ruok | nc localhost 2181 | grep imok
      interval: 10s
      timeout: 5s
      retries: 5

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    container_name: kafka
    depends_on:
      zookeeper:
        condition: service_healthy
    ports:
      - "9092:9092"
      - "9093:9093"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
      KAFKA_LISTENERS: INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://${KAFKA_EXTERNAL_HOST}:9093
      KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_DEFAULT_REPLICATION_FACTOR: 1
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_HEAP_OPTS: "-Xmx512M -Xms256M"
      KAFKA_LOG_RETENTION_HOURS: 24
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
    volumes:
      - kafka_data:/var/lib/kafka/data
    restart: unless-stopped

  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: cement-plant-cluster
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
      JAVA_OPTS: "-Xmx256M -Xms128M"
    restart: unless-stopped

volumes:
  zookeeper_data:
  kafka_data:
EOF
```

### Set external host (your EC2 public IP):
```bash
# Get EC2 public IP
export KAFKA_EXTERNAL_HOST=$(curl -s http://169.254.169.254/latest/meta-data/public-ipv4)
echo "Kafka external host: $KAFKA_EXTERNAL_HOST"

# Save to .env file for persistence
echo "KAFKA_EXTERNAL_HOST=$KAFKA_EXTERNAL_HOST" > .env
```

### Start Kafka:
```bash
docker-compose up -d
```

### Check status:
```bash
# View logs
docker-compose logs -f

# Check containers
docker ps
```

---

## 1.4 Create Kafka Topics

### Create topics script:
```bash
cat > create_topics.sh << 'SCRIPT'
#!/bin/bash
echo "Creating Kafka topics for Cement Plant Pipeline..."

# Sensor topics
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.sensors.readings --partitions 6 --replication-factor 1 --if-not-exists

docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.sensors.kiln --partitions 3 --replication-factor 1 --if-not-exists

docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.sensors.crusher --partitions 3 --replication-factor 1 --if-not-exists

docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.sensors.conveyor --partitions 2 --replication-factor 1 --if-not-exists

# Quality topics
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.quality.tests --partitions 2 --replication-factor 1 --if-not-exists

# Energy topic
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.energy.consumption --partitions 3 --replication-factor 1 --if-not-exists

# Alert topics
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.alerts.equipment --partitions 2 --replication-factor 1 --if-not-exists

# Dead letter queues
docker exec kafka kafka-topics --create --bootstrap-server kafka:9092 \
    --topic cement.dlq.sensors --partitions 1 --replication-factor 1 --if-not-exists

# List all topics
echo ""
echo "Topics created:"
docker exec kafka kafka-topics --list --bootstrap-server kafka:9092 | grep cement
SCRIPT

chmod +x create_topics.sh
./create_topics.sh
```

---

## 1.5 Test Kafka

### Produce test message:
```bash
# Start producer
docker exec -it kafka kafka-console-producer \
    --bootstrap-server kafka:9092 \
    --topic cement.sensors.readings

# Type a message and press Enter:
# {"sensor_id": "KILN-001-TEMP", "value": 1420.5, "timestamp": "2024-01-15T10:30:00Z"}
# Press Ctrl+C to exit
```

### Consume test message:
```bash
# Start consumer (in another terminal)
docker exec -it kafka kafka-console-consumer \
    --bootstrap-server kafka:9092 \
    --topic cement.sensors.readings \
    --from-beginning

# You should see the message you produced
# Press Ctrl+C to exit
```

### Access Kafka UI:
Open in browser: `http://<EC2-PUBLIC-IP>:8080`

---

## 1.6 Configure for External Access

### Update Security Group (if needed):
Ensure your local IP can access port 9093 (Kafka external) and 8080 (UI).

### Test from local machine:
```bash
# Install kafkacat/kcat locally
# macOS: brew install kcat
# Linux: apt install kafkacat

# Test connection
kcat -b <EC2-PUBLIC-IP>:9093 -L

# Or using Python (see data producers)
```

---

## 1.7 Auto-start on Reboot

### Create systemd service:
```bash
sudo tee /etc/systemd/system/kafka-cement.service << 'EOF'
[Unit]
Description=Kafka Cement Plant Pipeline
After=docker.service
Requires=docker.service

[Service]
Type=oneshot
RemainAfterExit=yes
WorkingDirectory=/home/ec2-user/kafka-cement-plant
ExecStart=/usr/local/bin/docker-compose up -d
ExecStop=/usr/local/bin/docker-compose down
User=ec2-user

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl enable kafka-cement
```

---

## 1.8 Memory Optimization for t2.micro

If you face memory issues (t2.micro has only 1GB RAM):

### Enable swap:
```bash
# Create 1GB swap file
sudo dd if=/dev/zero of=/swapfile bs=1M count=1024
sudo chmod 600 /swapfile
sudo mkswap /swapfile
sudo swapon /swapfile

# Make permanent
echo '/swapfile swap swap defaults 0 0' | sudo tee -a /etc/fstab
```

### Run minimal setup (without Kafka UI):
```bash
# Stop all
docker-compose down

# Start only Kafka and Zookeeper
docker-compose up -d zookeeper kafka
```

---

## Verification Checklist

- [ ] EC2 instance running (t2.micro)
- [ ] Docker and Docker Compose installed
- [ ] Kafka and Zookeeper containers running
- [ ] Topics created
- [ ] Can produce/consume test messages
- [ ] Kafka UI accessible (optional)
- [ ] External access working from local machine

---

## Troubleshooting

### Kafka not starting:
```bash
# Check logs
docker-compose logs kafka

# Common issue: not enough memory
# Solution: Add swap or remove kafka-ui
```

### Cannot connect externally:
```bash
# Check security group allows port 9093
# Check KAFKA_EXTERNAL_HOST is set correctly
cat .env

# Restart if needed
docker-compose down
docker-compose up -d
```

### Topics not created:
```bash
# Wait for Kafka to be healthy
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Then create topics
./create_topics.sh
```

---

**Next:** [02_create_s3_buckets.md](02_create_s3_buckets.md)
