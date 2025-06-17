use serde::{Deserialize, Serialize};
use serde_json;
use serde_json::Value;
use std::fs::{self};

const KEY_DELIVERY_COORDINATORS: &str = "coordinator_delivery";
const KEY_BACKUPS_COORDINATORS: &str = "backups_nodes";
const KEY_REG_RESTUARANTES: &str = "registros_restaurantes";
const KEY_GATEWAY_PAGO: &str = "gateway_pago";

pub const DEF_CONFIG_FILE: &str = "./config.json";

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct DistributedNodeSpec {
    pub ip: String,
    pub weight: usize,
}

pub fn parse_delivery_coordinators(
    value: Option<&Value>,
) -> Result<Vec<DistributedNodeSpec>, String> {
    match value {
        Some(Value::Array(registered_coordinators)) => {
            let mut res = registered_coordinators
                .iter()
                .filter_map(|itm| {
                    match serde_json::from_value::<DistributedNodeSpec>(itm.clone()) {
                        Ok(vl) => Some(vl),
                        Err(err) => {
                            println!("Failed deserial coordinator spec {}", err);
                            None
                        }
                    }
                })
                .collect::<Vec<_>>();

            res.sort_by_key(|a| a.weight);

            Ok(res)
        }
        _ => Err("Invalid format for delivery coordinators".to_string()),
    }
}

pub fn get_configs<T>(
    file: String,
    process: fn(serde_json::Map<String, Value>) -> Result<T, String>,
) -> Result<T, String> {
    let file1_content = fs::read_to_string(file).expect("Config file could be read properly");
    let json2: Value =
        serde_json::from_str(&file1_content).expect("Config file content was a json");

    //println!("READ JSON VALUE? {:?}", json2);

    match json2 {
        Value::Object(config) => process(config),
        _ => Err("Invalid format, not a json object/dictionary".to_string()),
    }
}

pub fn get_delivery_coordinators(file: String) -> Result<Vec<DistributedNodeSpec>, String> {
    get_configs(file, |config| {
        parse_delivery_coordinators(config.get(KEY_DELIVERY_COORDINATORS))
    })
}

pub fn get_backup_nodes(file: String) -> Result<Vec<DistributedNodeSpec>, String> {
    get_configs(file, |config| {
        parse_delivery_coordinators(config.get(KEY_BACKUPS_COORDINATORS))
    })
}

pub fn get_register_restaurants_nodes(file: String) -> Result<Vec<DistributedNodeSpec>, String> {
    get_configs(file, |config| {
        parse_delivery_coordinators(config.get(KEY_REG_RESTUARANTES))
    })
}


pub struct AllNodesSpec{
    pub backups: Vec<DistributedNodeSpec>,
    pub restaurantes: Vec<DistributedNodeSpec>,
    pub deliveries: Vec<DistributedNodeSpec>,
    pub gateway_pago: Vec<DistributedNodeSpec>,    
}

//#[allow(clippy::type_complexity)]
pub fn get_all_nodes(
    file: String,
) -> Result<AllNodesSpec,String> {
    get_configs(file, |config| {
        Ok(AllNodesSpec{
            backups: parse_delivery_coordinators(config.get(KEY_BACKUPS_COORDINATORS))?,
            restaurantes: parse_delivery_coordinators(config.get(KEY_REG_RESTUARANTES))?,
            deliveries: parse_delivery_coordinators(config.get(KEY_DELIVERY_COORDINATORS))?,
            gateway_pago: parse_delivery_coordinators(config.get(KEY_GATEWAY_PAGO))?,
        })
    })
}

pub fn get_backup_and_register_restaurants(
    file: String,
) -> Result<(Vec<DistributedNodeSpec>, Vec<DistributedNodeSpec>), String> {
    get_configs(file, |config| {
        let backups = parse_delivery_coordinators(config.get(KEY_BACKUPS_COORDINATORS))?;
        let restaurantes = parse_delivery_coordinators(config.get(KEY_REG_RESTUARANTES))?;
        Ok((backups, restaurantes))
    })
}

// Parsing for right IP

pub fn parse_nodes_spec(
    address: &String,
    cluster_addresses: &[DistributedNodeSpec],
) -> Result<(usize, Vec<String>), String> {
    match cluster_addresses.iter().position(|itm| itm.ip == *address) {
        Some(index) => {
            //let weight = cluster_addresses[index].weight;

            let peers = cluster_addresses
                .iter()
                .filter(|itm| itm.ip != *address)
                .map(|itm| itm.ip.clone())
                .collect::<Vec<_>>();

            Ok((index, peers))
        }

        None => Err("Address was not on the valid ips on config".to_string()),
    }
}
