use rand::Rng;
use rand::prelude::SliceRandom;
use rand::thread_rng;

pub fn choose_item<T>(vec: &Vec<T>) -> Option<&T> {
    vec.choose(&mut thread_rng())
}

pub fn should_do_something() -> bool {
    let mut rng = rand::thread_rng();
    rng.r#gen() // randomly true or false
}
