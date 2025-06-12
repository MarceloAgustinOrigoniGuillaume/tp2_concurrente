//use pedidos_rust::json_compare;

use pedidos_rust::wrappers::cluster_sender;
use pedidos_rust::testing::distributed_cluster_sender::DistributedClusterSender;

#[test]
fn simple_test() {

    let dist_sender = DistributedClusterSender::new_mock();



    assert!(
        dist_sender.addr_len() == 1,
        "ADDR LEN == 3"
    );
}


/*
#[test]
fn integration_simple_processing_few_games() {
    let (res_languages, res_games) =
        processing::process_files(&"./test_inputs/simple_output".to_string(), 1);
    let out = processing::create_json_obj(&res_languages, &res_games);

    let res =
        json_compare::compare_json_to_files(&out, &"./test_outputs/simple_output.json".to_string());
    assert!(
        res.is_none(),
        "Expected no differences between given and expected jsons, but differences were found."
    );
}

#[test]
fn integration_time_comparison() {
    let (res_languages, res_games) =
        processing::process_files(&"./test_inputs/small_run".to_string(), 2);
    let out = processing::create_json_obj(&res_languages, &res_games);

    let res =
        json_compare::compare_json_to_files(&out, &"./test_outputs/small_run.json".to_string());
    assert!(
        res.is_none(),
        "Expected no differences between given and expected jsons, but differences were found."
    );
}

#[test]
fn simple_integrity_comparison() {
    let path_input = &"./test_inputs/simple_output".to_string();
    let (res_languages, res_games) = processing::process_files(path_input, 1);
    let (res_languages2, res_games2) = processing::process_files(path_input, 2);
    let out = processing::create_json_obj(&res_languages, &res_games);
    let out2 = processing::create_json_obj(&res_languages2, &res_games2);

    let res = json_compare::compare_json_objs(&out, &out2);
    assert!(
        res.is_none(),
        "Expected no differences between results given by 1/2 threads, but differences were found."
    );
}

#[test]
fn simple_lexicoordering_20_times() {
    let path_input = &"./test_inputs/lexico_output".to_string();
    let (res_languages, res_games) = processing::process_files(path_input, 1);
    let out = processing::create_json_obj(&res_languages, &res_games);

    for i in 0..20 {
        let (res_languages2, res_games2) = processing::process_files(path_input, 2);
        let out2 = processing::create_json_obj(&res_languages2, &res_games2);

        let res = json_compare::compare_json_objs(&out, &out2);
        assert!(
            res.is_none(),
            "Expected no differences between results given by 1/2 threads, but differences were found. at iter {}",
            i + 1
        );
    }
}
*/