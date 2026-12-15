#include <grpcpp/grpcpp.h>
#include "supermaster/supermaster_service.hpp"
#include <iostream>
int main(int argc, char** argv) {
    const std::string address = argc > 1 ? argv[1] : "127.0.0.1:7000";
    SupermasterServiceImpl service;
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    auto server = builder.BuildAndStart();
    if (!server) { std::cerr << "Failed to start Supermaster\n"; return 1; }
    std::cout << "Supermaster listening on " << address << '\n';
    server->Wait();
    return 0;
}
