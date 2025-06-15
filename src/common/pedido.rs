use serde::{Serialize, Deserialize};

#[derive(Debug,Clone)]
#[derive(Serialize, Deserialize)]
pub struct Pedido {
    pub comensal: String,
    pub monto: i32,
    pub ubicacion_comensal: (i32, i32),
}

impl Pedido {
    pub fn new(comensal: String, monto: i32, ubicacion_comensal: (i32, i32)) -> Self{
        Self {
            comensal: comensal,
            monto: monto,
            ubicacion_comensal: ubicacion_comensal,
        }
    }

    /*
    pub fn new_tuple(data: &mut (std::string::String, i32, (i32, i32))) -> Self{
        Self {
            comensal: data.0.clone(),
            monto: data.1,
            ubicacion_comensal: (data.1.0, data.1.1),
        }
    }
    */

}