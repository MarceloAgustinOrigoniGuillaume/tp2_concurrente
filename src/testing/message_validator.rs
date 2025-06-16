use crate::testing::actor_messages::EventValidator;
use std::time::Instant;

#[derive(Debug)]
pub struct MessageValidator {
    messages: Vec<EventValidator>,
}

impl MessageValidator {
    pub fn new() -> Self {
        Self {
            messages: Vec::new(),
        }
    }
    pub fn from(messages: Vec<EventValidator>) -> Self {
        Self { messages: messages }
    }

    pub fn from_iter<K>(iterator: K) -> Self
    where
        K: IntoIterator<Item = EventValidator>,
    {
        Self {
            messages: iterator.into_iter().collect::<Vec<_>>(),
        }
    }

    pub fn iter(&self) -> std::slice::Iter<'_, EventValidator> {
        self.messages.iter()
    }
    // 'a
    pub fn replace_with<K>(&mut self, iterator: K)
    where
        K: IntoIterator<Item = EventValidator>,
    {
        self.messages = iterator.into_iter().collect::<Vec<_>>();
    }

    pub fn push(&mut self, validator: EventValidator) {
        self.messages.push(validator);
    }

    pub fn len(&self) -> usize {
        self.messages.len()
    }

    pub fn get(&self, index: usize) -> EventValidator {
        self.messages[index].clone()
    }

    pub fn get_ref(&self, index: usize) -> &'_ EventValidator {
        &self.messages[index]
    }


    pub fn assert<K: Fn(&EventValidator)>(&self, index: usize, validator: K) {
        (validator)(&self.messages[index])
    }

    pub fn show(&self) {
        let ind: usize = 0;
        println!(
            "\n----------SHOW VALIDATOR MESSAGES {}",
            self.messages.len()
        );
        for message in &self.messages {
            println!("{} => {:?}", ind, message);
        }
        println!("----------SHOW VALIDATOR MESSAGES END\n");
    }
}
