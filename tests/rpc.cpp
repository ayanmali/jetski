// include "../rpc/event_loop/event_loop.hpp"
#include "../client/client.hpp"
#include <cstdio>
#include <thread>
#include <iostream>

int main(int argc, char* argv[]) {
	if (argc < 3 || std::strcmp(argv[1], "--id") != 0) {
		std::cout << "Must provide node ID argument (e.g. `... [--id id]`)\n";
		return 1;
	}
	const NodeID my_id = std::stoi(argv[2]);
	std::cout << "node id = " << my_id << "\n";

    std::cout << "Testing RPC correctness\n";
    auto apply_func = [](FILE* state_machine_fp, const LogEntry& entry) {
        ::fseek(state_machine_fp, 0, SEEK_END);
        int num{69};
        ::fwrite(&num, sizeof(num), 1, state_machine_fp);
    };

    auto on_commit = [](std::span<LogEntry> entries, int idx){
        std::cout << "on commit callback - index = " << idx << "\n";
		std::cout << "size of entries = " << entries.size() << "\n";
        std::cout << "committed entries:\n";
		std::cout << "span address = " << &entries << "\n";
        for (const LogEntry& e : entries) {
            std::cout << "term = " << e.term << ", ";
            std::cout << "data = {";
            for (std::byte b : e.data_) {
                std::cout << static_cast<int>(b) << ", ";
            }
            std::cout << "}\n";
        }
    };
    auto on_read = [](FILE*, int idx){
        std::cout << "on read callback - index = " << idx << "\n";
    };

    using Client = RaftClient<decltype(apply_func), decltype(on_commit), decltype(on_read)>;
    Client c{};
    std::optional<std::string> client_err = Client::CreateRaftClient(c, std::move(apply_func), std::move(on_commit), std::move(on_read), my_id);
    if (client_err) {
        #ifdef DEBUG
        std::cout << client_err.value() << "\n";
        #endif
        return 1;
    }

    std::byte one[CMD_SIZE] = {std::byte{0x00}, std::byte{0x12}, std::byte{0x34}, std::byte{0x56}};
    std::byte two[CMD_SIZE] = {std::byte{0x01}, std::byte{0x69}, std::byte{0x67}, std::byte{0x91}};
    std::byte three[CMD_SIZE] = {std::byte{0x02}, std::byte{0x11}, std::byte{0x22}, std::byte{0x33}};

    auto data = std::vector<const std::byte*>{
        one,
        two,
        three
    };

    c.Start();
    c.AppendCommands(data);
    std::this_thread::sleep_for(std::chrono::seconds(15));
    FILE* read_state = ::fopen("read_state.txt", "w+");
    if (read_state == nullptr) {
        c.Stop();
        std::cout << "Test Failed - failed to open file for storing read state\n";
    }
    std::this_thread::sleep_for(std::chrono::seconds(10));
    c.ReadState(read_state);
    c.Stop();

    std::cout << "Test Passed\n";
}
