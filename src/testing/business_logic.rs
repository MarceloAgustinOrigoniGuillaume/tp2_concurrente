use rand::Rng;
use rand::prelude::SliceRandom;
use rand::thread_rng;


// Let choose item still be random? 
pub fn choose_item<T>(vec: &Vec<T>) -> Option<&T>{
    vec.choose(&mut thread_rng())
}



// For now lets always return true.. to make it configurable .. for the future!
pub fn should_do_something() -> bool{
    true
}