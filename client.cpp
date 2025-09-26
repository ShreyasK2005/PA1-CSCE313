/*
	Original author of the starter code
    Tanzir Ahmed
    Department of Computer Science & Engineering
    Texas A&M University
    Date: 2/8/20
	
	Please include your Name, UIN, and the date below
	Name:Shreyas Kumar
	UIN: 533004707
	Date: 09/23/25
*/
#include "common.h"
#include "FIFORequestChannel.h"

#include <bits/stdc++.h>   
#include <sys/wait.h>      
#include <sys/stat.h>      
#include <unistd.h>        
using namespace std;

static inline void checkDir(const string& path);

static int client_buffer_capacity = MAX_MESSAGE;

// basic container
struct CLI {
    bool haveP = false;
    bool haveT = false;
    bool haveE = false;
    bool haveF = false;
    bool newC  = false;

    int    p = 1;
    double t = 0.0;
    int    e = 1;

    string filename;
    int    m = MAX_MESSAGE;
};
// launcehs server as a child with specified buffer cap
pid_t launchSChild(int bufferCap) {

    pid_t pid = fork();

    if (pid < 0) {
        return -1;
    }
    if (pid == 0) {
        string mstr = to_string(bufferCap);
        execl("./server", "server", "-m", mstr.c_str(), (char*)nullptr);
        return -1;
    }
    return pid;
}
// quit message for chanel
void quitM(FIFORequestChannel* chaneel) {
    if (!chaneel) {
        return;
    }

    MESSAGE_TYPE m = QUIT_MSG;

    chaneel->cwrite(&m, sizeof(MESSAGE_TYPE));
}
//for one request regarding datum
double reqD(FIFORequestChannel* chaneel, int p, double t, int e) {

    datamsg dmsg(p, t, e);
    char reqbuf[sizeof(datamsg)];

    memcpy(reqbuf, &dmsg, sizeof(dmsg));

    chaneel->cwrite(reqbuf, sizeof(dmsg));

    double reply = 0.0;

    chaneel->cread(&reply, sizeof(double));

    return reply;
}
// checks if a directeory is there
static inline void checkDir(const string& path) {
    struct stat st{};

    if (stat(path.c_str(), &st) == -1) {

        if (mkdir(path.c_str(), 0700) == -1 && errno != EEXIST) {

            EXITONERROR("mkdir received/");
        }
    }
}
// this build csv for the first thousand points by requesting data thru DATA_MSG
void checkThou(FIFORequestChannel* chaneel, int p, int k = 1000) {
    checkDir("received");

    string srcP = "BIMDC/" + to_string(p) + ".csv";
    ifstream src(srcP);
    if (!src.good()) {
        EXITONERROR(("open " + srcP).c_str());
    }

    ofstream out("received/x1.csv", ios::binary | ios::trunc);
    if (!out.good()) {
        EXITONERROR("open received/x1.csv");
    }

    string line;
    for (int i = 0; i < k; i++) {
        if (!getline(src, line)) {
            break;
        }
        out << line << "\n";

        size_t c1 = line.find(',');
        size_t c2 = (c1 == string::npos) ? string::npos : line.find(',', c1 + 1);
        if (c1 != string::npos && c2 != string::npos) {
            double t = stod(line.substr(0, c1));
            (void)reqD(chaneel, p, t, 1);
            (void)reqD(chaneel, p, t, 2);
        }
    }

    out.close();
}
// recieve and write to a file
void fileRW(FIFORequestChannel* chaneel, const string& raw_fname) {
    string fname = raw_fname;

    filemsg fINIT(0, 0);

    vector<char> req(sizeof(filemsg) + fname.size() + 1);
    memcpy(req.data(), &fINIT, sizeof(filemsg));

    strcpy(req.data() + sizeof(filemsg), fname.c_str());

    chaneel->cwrite(req.data(), (int)req.size());

    int64_t fS = 0;

    if (chaneel->cread(&fS, sizeof(int64_t)) != (int)sizeof(int64_t)) {

        EXITONERROR("read file size");
    }

    checkDir("received");

    string oP = "received/" + fname;

    FILE* out = fopen(oP.c_str(), "wb+");

    if (!out) {
        EXITONERROR("open output file");
    }

    vector<char> readbuf(client_buffer_capacity);

    int64_t oShift = 0;

    while (oShift < fS) {

        int chunk = (int)min((int64_t)client_buffer_capacity, fS - oShift);


        filemsg f(oShift, chunk);
        vector<char> packet(sizeof(filemsg) + fname.size() + 1);
        memcpy(packet.data(), &f, sizeof(filemsg));

        strcpy(packet.data() + sizeof(filemsg), fname.c_str());

        chaneel->cwrite(packet.data(), (int)packet.size());

        int total = 0;
        while (total < chunk) {
            int n = chaneel->cread(readbuf.data() + total, chunk - total);

            if (n <= 0) {
				
                EXITONERROR("short read from channel");
            }
            total += n;
        }

        fseek(out, oShift, SEEK_SET);

        fwrite(readbuf.data(), 1, total, out);

        oShift += total;
    }
    fclose(out);
}
// this parses CLI flags
CLI cliParser(int argc, char* argv[]) {

    CLI cli;

    int opt;
    while ((opt = getopt(argc, argv, "p:t:e:f:m:c")) != -1) {

        switch (opt) {
            case 'p': { 
				cli.haveP = true; 
				cli.p = stoi(optarg);    
				break; 
			}
            case 't': { 
				cli.haveT = true; 
				cli.t = stod(optarg);    
				break; 
			}

            case 'e': { 
				cli.haveE = true; 
				cli.e = stoi(optarg);    
				break; 
			}
            case 'f': 
			{ 
				cli.haveF = true; 
				cli.filename = optarg;   
				break; 
			}
            case 'm': { 
				cli.m = stoi(optarg);                     
				break; 
			}
            case 'c': { 
				cli.newC = true;                           
				break; 
			}
            default:  { 
				break; 
			}
        }
    }
    return cli;
}
// runs program
int main(int argc, char* argv[]) {
    CLI cli = cliParser(argc, argv);

	if(cli.m > 0){
		client_buffer_capacity = cli.m;
	}
	else{
		client_buffer_capacity = MAX_MESSAGE;
	}

    pid_t sPID = launchSChild(client_buffer_capacity);

    FIFORequestChannel cTrol("control", FIFORequestChannel::CLIENT_SIDE);
    FIFORequestChannel* channel = &cTrol;

    // new cchaneel createion
    std::unique_ptr<FIFORequestChannel> data_guard;
    
    if (cli.newC) {
        MESSAGE_TYPE m = NEWCHANNEL_MSG;
        cTrol.cwrite(&m, sizeof(MESSAGE_TYPE));

        char namebuf[64] = {0};
        cTrol.cread(namebuf, sizeof(namebuf));

        data_guard.reset(new FIFORequestChannel(namebuf, FIFORequestChannel::CLIENT_SIDE));
        channel = data_guard.get();
    }


    if (cli.haveF) 
	{
        fileRW(channel, cli.filename);
    } 
	else if (cli.haveP && cli.haveT && cli.haveE) 
	{
        double v = reqD(channel, cli.p, cli.t, cli.e);
        cout << "For person " << cli.p << ", at time " << cli.t << ", the value of ecg " << cli.e << " is " << v << endl;
    } 
	else if (cli.haveP && !cli.haveT && !cli.haveE && !cli.haveF) 
	{
        checkThou(channel, cli.p);
    } 

    if (data_guard) {
        quitM(channel);
    }
    quitM(&cTrol);

    int status = 0;
    waitpid(sPID, &status, 0);
    return 0;
}