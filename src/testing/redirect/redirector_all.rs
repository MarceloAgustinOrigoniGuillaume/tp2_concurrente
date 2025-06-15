use crate::testing::redirect::event_redirector::EventRedirector;
use crate::testing::redirect::cluster_event_redirector::ClusterEventRedirector;

pub trait RedirectorAll : EventRedirector+ ClusterEventRedirector{
}