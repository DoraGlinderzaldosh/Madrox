#include <grpcpp/grpcpp.h>
#include "supermaster/supermaster_service.hpp"
#include "supermaster/storage/postgres_store.hpp"
#include <cstdlib>
#include <iostream>
#include <string>

int main(int argc, char** argv) {
    const std::string address = argc > 1 ? argv[1] : "127.0.0.1:7000";
    const char* configured = std::getenv("GPU_LB_DATABASE_URL");
    const char* password = std::getenv("POSTGRES_PASSWORD");
    if (!configured && !password) {
        std::cerr << "Set GPU_LB_DATABASE_URL or POSTGRES_PASSWORD before starting Supermaster\n";
        return 1;
    }
    const std::string connectionString = configured ? configured :
        "host=127.0.0.1 port=5433 dbname=gpu_load_balancer user=gpu_lb_user password=" + std::string(password);
    try {
        PostgresStore store(connectionString);
        store.initialize();
        SupermasterServiceImpl service(store);
        grpc::ServerBuilder builder;
        builder.AddListeningPort(address, grpc::InsecureServerCredentials());
        builder.RegisterService(&service);
        auto server = builder.BuildAndStart();
        if (!server) {
            std::cerr << "Failed to start Supermaster\n";
            return 1;
        }
        std::cout << "Supermaster listening on " << address << '\n';
        server->Wait();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Supermaster startup failed: " << error.what() << '\n';
        return 1;
    }
}
