use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

fn to_json_string<T: Serialize>(val: &T) -> serde_json::Result<String> {
    serde_json::to_string(val)
}

#[derive(Debug, Clone)]
pub struct Event {
    pub event_type: String,
    pub data: String,
}

impl Event {
    pub fn new(event_type: &str, data: &str) -> Self {
        Event {
            event_type: event_type.to_string(),
            data: data.to_string(),
        }
    }

    pub fn from_serial<T: Serialize>(event_type: &str, data: &T) -> Self {
        Event {
            event_type: event_type.to_string(),
            data: to_json_string(data).expect("Serializable should serialize without errors."),
        }
    }

    // Serializing/ Sending/receiving.
    pub async fn send_to<W: AsyncWrite + Unpin>(&self, writer: &mut W) -> std::io::Result<()> {
        let event_type_bytes = self.event_type.as_bytes();
        let data_bytes = self.data.as_bytes();

        // Write lengths and content.. on big endian!
        writer
            .write_all(&(event_type_bytes.len() as u32).to_be_bytes())
            .await?;
        writer.write_all(event_type_bytes).await?;

        writer
            .write_all(&(data_bytes.len() as u32).to_be_bytes())
            .await?;
        writer.write_all(data_bytes).await?;

        writer.flush().await
    }

    pub async fn read_from<R: AsyncRead + Unpin>(reader: &mut R) -> std::io::Result<Self> {
        let mut len_buf = [0u8; 4];

        // Read event type.
        reader.read_exact(&mut len_buf).await?;
        let type_len = u32::from_be_bytes(len_buf) as usize;

        let mut type_buf = vec![0u8; type_len];
        reader.read_exact(&mut type_buf).await?;

        // Read data/'payload'
        reader.read_exact(&mut len_buf).await?;
        let data_len = u32::from_be_bytes(len_buf) as usize;

        let mut data_buf = vec![0u8; data_len];
        reader.read_exact(&mut data_buf).await?;

        let event_type = String::from_utf8(type_buf)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let data = String::from_utf8(data_buf)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        Ok(Event { event_type, data })
    }

    pub fn deserialize_data<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.data)
    }
}
