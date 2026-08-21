using System;
using System.Collections.Generic;
using System.Text;

namespace H.Pipes.Bidirectional
{
    /// <summary>
    /// 消息信封 - 包装所有通信消息
    /// </summary>
    [Serializable]
    public class MessageEnvelope
    {
        public Guid CorrelationId { get; set; }
        public MessageType Type { get; set; }
        public string ServiceKey { get; set; } = string.Empty;
        public string ClientKey { get; set; } = string.Empty;
        public string TopicRouter { get; set; } = string.Empty;
        public byte[] Payload { get; set; } = new byte[0];
        public DateTime Timestamp { get; set; }

        public byte[] Serialize()
        {
            using (var ms = new System.IO.MemoryStream())
            using (var writer = new System.IO.BinaryWriter(ms))
            {
                writer.Write(CorrelationId.ToByteArray());
                writer.Write((byte)Type);
                writer.Write(ServiceKey ?? string.Empty);
                writer.Write(ClientKey ?? string.Empty);
                writer.Write(TopicRouter ?? string.Empty);
                writer.Write(Payload?.Length ?? 0);
                if (Payload != null && Payload.Length > 0)
                {
                    writer.Write(Payload);
                }
                writer.Write(Timestamp.ToBinary());
                return ms.ToArray();
            }
        }

        public static MessageEnvelope Deserialize(byte[] data)
        {
            using (var ms = new System.IO.MemoryStream(data))
            using (var reader = new System.IO.BinaryReader(ms))
            {
                var envelope = new MessageEnvelope
                {
                    CorrelationId = new Guid(reader.ReadBytes(16)),
                    Type = (MessageType)reader.ReadByte(),
                    ServiceKey = reader.ReadString(),
                    ClientKey=reader.ReadString(),
                    TopicRouter=reader.ReadString(),
                };

                var payloadLength = reader.ReadInt32();
                if (payloadLength > 0)
                {
                    envelope.Payload = reader.ReadBytes(payloadLength);
                }

                envelope.Timestamp = DateTime.FromBinary(reader.ReadInt64());
                return envelope;
            }
        }
    }
}
