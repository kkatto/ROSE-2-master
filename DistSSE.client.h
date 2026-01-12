/* 
 * Created by Xiangfu Song on 10/21/2016.
 * Email: bintasong@gmail.com
 * 
 */
#ifndef DISTSSE_CLIENT_H
#define DISTSSE_CLIENT_H

extern "C"
{
#include <openssl/aes.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
}
#include <iostream>
#include <grpc++/grpc++.h>
#include <experimental/filesystem>
#include <math.h>
#include "DistSSE.grpc.pb.h"
#include "DistSSE.Util.h"
#include "common.h"
#include "logger.h"
#include "KUPRF.h"



using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReaderInterface;
using grpc::ClientWriterInterface;
using grpc::ClientAsyncResponseReaderInterface;
using grpc::Status;
using namespace CryptoPP;
using namespace std;

// 用来生成 kw
byte k_s[17] = "0123456789abcdef";
byte iv_s[17] = "0123456789abcdef";

/*
// 用来生成加密 label
byte k_l[17] = "abcdef1234567890";
byte iv_l[17] = "0123456789abcdef";

// 用来生成搜索 token
byte k_st[17] = "123456789abcdef0";
byte iv_st[17] = "0abcdef123456789";
*/

extern int max_keyword_length;
extern int max_nodes_number;

namespace DistSSE {

    class Client {
    private:
        std::unique_ptr <RPC::Stub> stub_;
        rocksdb::DB *cs_db;
        std::mutex sc_mtx;
        std::mutex uc_mtx;
        std::map <std::string, std::string> sc_mapper; // 哈希表存储search counter
        std::map <std::string, size_t> uc_mapper; // 哈希表存储update counter

        //ROSE
        unsigned char Kse[16];
        std::map<std::string,int> LastId;
        std::map<std::string, std::string> LastK, LastS, LastR;
        std::map<std::string, OpType> LastOp;
        int N = 16384; //2^14
        //int N = 32768;
        //int N = 1024; //2^10
    

        int Enc_id(std::string &C_out, const int id)
        {
            AES_KEY aes_key;
            unsigned char iv[16], iv1[16];
            unsigned char cipher_out[CIPHER_SIZE];
            unsigned char plain[CIPHER_SIZE - 16];

            RAND_bytes(iv, 16);
            memcpy(iv1, iv, 16);

            memset(plain, 0, CIPHER_SIZE - 16);
            strncpy((char *) plain, (char*)&id, 4);

            AES_set_encrypt_key(this->Kse, 128, &aes_key);
            AES_cbc_encrypt(plain, cipher_out, CIPHER_SIZE - 16, &aes_key, iv, AES_ENCRYPT);

            memcpy(cipher_out + CIPHER_SIZE - 16, iv1, 16);
            C_out.assign((char *) cipher_out, CIPHER_SIZE);
            return 0;
        }
        int Dec_id(int &id_out, const string &C_in)
        {
            AES_KEY aes_key;
            unsigned char iv[16];
            unsigned char plain_out[CIPHER_SIZE];

            memset(plain_out, 0, CIPHER_SIZE);
            memcpy(iv, C_in.c_str() + CIPHER_SIZE - 16, 16);

            AES_set_decrypt_key(this->Kse, 128, &aes_key);
            print_hex(this->Kse,16);

            AES_cbc_encrypt((const unsigned char *) C_in.c_str(), plain_out, CIPHER_SIZE - 16, &aes_key, iv, AES_DECRYPT);

            memcpy(&id_out, plain_out, 4);

            return 0;
        }

        //ROSE^2
        unsigned char K_f[16];
        unsigned char K_s[16];
        std::map <std::string, ST_value> ST;
        //temp
        map<pair<string,string>,int> OD_del;
        map<pair<string,int>,I_n> OD_tree;

    public:
        int get_Number(){
            return LastId.size();
        }

        Client(std::shared_ptr <Channel> channel, std::string db_path) : stub_(RPC::NewStub(channel)) {
            RAND_bytes(this->K_s, 16);
            RAND_bytes(this->K_f, 16);
            rocksdb::Options options;
            // Util::set_db_common_options(options);
            // set options for merge operation
            rocksdb::Options simple_options;
            simple_options.create_if_missing = true;
            simple_options.merge_operator.reset(new rocksdb::StringAppendOperator());
            simple_options.use_fsync = true;
            rocksdb::Status status = rocksdb::DB::Open(simple_options, db_path, &cs_db);
            // load all sc, uc to memory
            rocksdb::Iterator *it = cs_db->NewIterator(rocksdb::ReadOptions());
            std::string key;
            std::string value;
            size_t counter = 0;
            //初始化KUPRF，不然会段错误
            KUPRF::init();
            std::cout << "--------The content of Rocksdb------------" << std::endl;
            for (it->SeekToFirst(); it->Valid(); it->Next()) {
                //ROSE
                key = it->key().ToString();
                value = it->value().ToString();
                if(key[0] == 'u'){
                    ST[key.substr(1, key.length() - 1)].K_u = value;
                }else if(key[0] == 'k'){
                    ST[key.substr(1, key.length() - 1)].delta_k = value;
                }else if(key[0] == 'i'){
                    ST[key.substr(1, key.length() - 1)].cnt_i = std::stoi(value);
                }else if(key[0] == 'd'){
                    ST[key.substr(1, key.length() - 1)].cnt_d = std::stoi(value);
                }else if(key[0] == 's'){
                    ST[key.substr(1, key.length() - 1)].sn = std::stoi(value);
                }else if(key[0] == 'L'){
                    ST[key.substr(1, key.length() - 1)].lastL = value;
                }else if(key == "Ks"){
                    memcpy((char*)K_s, value.c_str(),16); //注意改一下rose
                }else if(key == "Kf"){
                    memcpy((char*)K_f, value.c_str(),16);
                }
                counter++;
            }
            std::cout << "------------------------------------------" << std::endl;
            // assert( it->status().ok() ); // Check for any errors found during the scan
            /*if(it->status().ok() == 0 ) */{
                std::cout << "client db status: " << it->status().ToString() << std::endl;
            }
            delete it;
            //std::cout << "Just remind, previous keyword counter: " << counter / 2 << std::endl;
            std::cout << "Just remind, previous keyword counter: " << counter / 5 << std::endl;
        }

        ~Client() {
            //ROSE save to rocksdb
            size_t keyword_counter = 0;
            std::map<std::string, ST_value>::iterator it;
            for(it = ST.begin(); it != ST.end(); it++){
                store("u"+it->first, it->second.K_u);
                store("k"+it->first, it->second.delta_k);
                store("i"+it->first, to_string(it->second.cnt_i));
                store("d"+it->first, to_string(it->second.cnt_d));
                store("s"+it->first, to_string(it->second.sn));
                store("L"+it->first, it->second.lastL);
                keyword_counter ++;
            }

            std::string K_s_str;
            std::string K_f_str;
            K_s_str.assign((char*)K_s,16);
            K_f_str.assign((char*)K_f,16);
            store("Ks", K_s_str);
            store("Kf", K_f_str);

            std::cout << "Total keyword: " << keyword_counter << std::endl;
            delete cs_db;
            std::cout << "Bye~ " << std::endl;
            KUPRF::clean();
        }

        int store(const std::string k, const std::string v) {
            rocksdb::Status s = cs_db->Delete(rocksdb::WriteOptions(), k);
            s = cs_db->Put(rocksdb::WriteOptions(), k, v);
            if (s.ok()) return 0;
            else return -1;
        }

        //计算sn
        int getSn_Rose_2(int cnt_i){
            int Sn = 0;
            int j = ceil(log2(cnt_i));
            Sn = ceil(cnt_i * 1.0 / pow(2,j)) + N/pow(2,j-1)*(pow(2,j)-1);
            return Sn;
        }
        std::vector<int> get_internal_nodes_Rose_2(int cnt_i){
            //cout<<"in get_internal_nodes_Rose_2"<<endl;
            //cout<<"cnt_i:"<<cnt_i<<endl;
            std::vector<int> res;
            for(int j=log2(N);j>=1;j--){
                res.push_back(ceil(cnt_i * 1.0 / pow(2,j)) + N / pow(2,j-1) * (pow(2,j)-1));
                //cout<<ceil(cnt_i * 1.0 / pow(2,j)) + N / pow(2,j-1) * (pow(2,j)-1)<<endl;
            }
            return res;
        }
        
        OMAPFindMessage gen_findMessage(std::string w, std::string idorn, int flag){
            OMAPFindMessage findMessage;
            findMessage.set_w(w);
            findMessage.set_idorn(idorn);
            findMessage.set_flag(flag);
            return findMessage;
        }

        batchOMAPFindMessage gen_batchFindMessage(std::string w, vector<std::string> idorn, int flag){
            batchOMAPFindMessage batchFindMessage;
            batchFindMessage.set_w(w);
            for(int i=0;i<idorn.size();i++){
                batchFindMessage.add_idorn(idorn[i]);
            }
            batchFindMessage.set_flag(flag);
            return batchFindMessage;
        }

        OMAPInsertMessage gen_insertMessage(std::string w, std::string id, int flag, std::string value){
            OMAPInsertMessage insertMessage;
            insertMessage.set_w(w);
            insertMessage.set_idorn(id);
            insertMessage.set_flag(flag);
            insertMessage.set_value(value);
            return insertMessage;
        } 

        string InToString(I_n In) {
            string res;
            res = to_string(In.Node) + "*" + to_string(In.Num) + "*" + to_string(In.lNode) + "*" + to_string(In.lNum) + "*" + to_string(In.rNode) + "*" + to_string(In.rNum) + "*";
            return res;
        }

        I_n StringToIn(string InString) {
            I_n In;
            vector<int> res;
            int index1 = 0;
            int index2 = 0;
            for (; index2 < InString.length(); index2++) {
                if (InString[index2] == '*') {
                    res.push_back(atoi(InString.substr(index1, index2 - index1).c_str()));
                    index1 = index2 + 1;
                }
            }
            In.Node = res[0];
            In.Num = res[1];
            In.lNode = res[2];
            In.lNum = res[3];
            In.rNode = res[4];
            In.rNum = res[5];
            return In;
        }

        std::string gen_zero_L(int length, string K_u, KUPRF kuprf){
            string L;
            unsigned char buf_L[256];
            string zero(length,'0');
            std::string hash = Util::H1(zero);
            kuprf.Eval(buf_L, (unsigned char*)K_u.c_str(), hash);
            L.assign((char*)buf_L,33);
            return L;
        }

        int Update_Rose_2(std::string w, std::string id, int op){
            KUPRF kuprf;
            unsigned char buf_K_u[256];
            unsigned char buf_PRF[256];
            unsigned char buf_kuprf[256];
            std::string K_u;
            std::string delta_k;
            std::string PRF;
            int cnt_i;
            int cnt_d;
            int sn;
            std::string lastL;
            std::string L;
            std::string C;
            std::string D;
            OMAPFindMessage findMessage;
            OMAPFindReply findReply;
            OMAPInsertMessage insertMessage;
            //add
            if(op == 1){
                // if(OD_del.find(make_pair(w,id)) != OD_del.end()){
                //     return -1;
                // }
                findMessage = gen_findMessage(w,id,0);
                ClientContext context;
                stub_->OMAPFind(&context,findMessage,&findReply);
                if(findReply.value() != ""){
                    return -1;
                }
                if(ST.find(w) == ST.end()){
                    kuprf.key_gen(buf_K_u);
                    K_u.assign((char*) buf_K_u,32);
                    delta_k = K_u;
                    cnt_i = 0;
                    cnt_d = 0;
                    sn = 0;
                    lastL = gen_zero_L(33, K_u, kuprf);
                }else{
                    K_u = ST[w].K_u;
                    delta_k = ST[w].delta_k;
                    cnt_i = ST[w].cnt_i;
                    cnt_d = ST[w].cnt_d;
                    sn = ST[w].sn;
                    lastL = ST[w].lastL;
                }
                cnt_i++;
                //OD_del[make_pair(w,id)] = cnt_i;
                insertMessage = gen_insertMessage(w,id,0,std::to_string(cnt_i));
                ClientContext context1;
                ExecuteStatus exec_status;
                stub_->OMAPInsert(&context1,insertMessage,&exec_status);
                sn = getSn_Rose_2(cnt_i);
                
                PRF_F(buf_PRF, K_f, w);
                PRF.assign((char*) buf_PRF, 32);
                std::string hash = Util::H1(PRF+std::to_string(cnt_i)+"1");
                kuprf.Eval(buf_kuprf, (unsigned char*)K_u.c_str(), hash);
                L.assign((char*) buf_kuprf, 33);
                // cout<<cnt_i<<"-L:"<<Util::str2hex(L)<<endl;
                D = Util::Xor(hash + "0",lastL);
                // cout<<cnt_i<<"-lastL:"<<Util::str2hex(lastL)<<endl;
                // cout<<cnt_i<<"-D:"<<Util::str2hex(D)<<endl;
                //print_hex((unsigned char*)L.c_str(),L.length());
                C = Util::Enc(K_s,16,id);
                // cout<<cnt_i<<"-C:"<<Util::str2hex(C)<<endl;
                ST[w].K_u = K_u;
                ST[w].delta_k = delta_k;
                ST[w].cnt_i = cnt_i;
                ST[w].cnt_d = cnt_d;
                ST[w].sn = sn;
                ST[w].lastL = L;
                //send to server
                ClientContext context3;
                UpdateRequestMessage_Rose_2 request;
                request.set_l(L);
                request.set_c(C);
                request.set_d(D);
                stub_->update_Rose_2(&context3,request,&exec_status);
            }
            //del
            else if(op == 0){
                findMessage = gen_findMessage(w,id,0);
                ClientContext context;
                stub_->OMAPFind(&context,findMessage,&findReply);
                if(findReply.value() == ""){
                    return -1;
                }
                // if(OD_del.find(make_pair(w,id)) == OD_del.end()){
                //     return -1;
                // }
                K_u = ST[w].K_u;
                delta_k = ST[w].delta_k;
                cnt_i = ST[w].cnt_i;
                cnt_d = ST[w].cnt_d;
                sn = ST[w].sn;

                cnt_d++;
                cnt_i = atoi(findReply.value().c_str());
                std::vector<int> NN = get_internal_nodes_Rose_2(cnt_i);
                //batchFind N;
                batchOMAPFindMessage batchFindRequest;
                for(int i=0;i<NN.size();i++){
                    batchFindRequest.set_w(w);
                    batchFindRequest.add_idorn(to_string(NN[i]));
                    batchFindRequest.set_flag(1);
                }

                // 读取返回列表
                batchOMAPFindReply batchFindReply;
                ClientContext context1;
                stub_->batchOMAPFind(&context1,batchFindRequest,&batchFindReply);
                vector<I_n> Ins;
                for(int i=0;i<batchFindReply.value_size();i++){
                    I_n In;
                    if(batchFindReply.value(i) == ""){
                        In.Node = NN[i];
                        In.Num = 0;
                        In.lNum = 0;
                        In.rNum = 0;
                        if(i == NN.size()-1){
                            //如果是最后一个，那么左右子节点是叶子节点
                            In.lNode = cnt_i % 2 == 0?cnt_i - 1:cnt_i;
                            In.rNode = cnt_i % 2 == 0?cnt_i:cnt_i + 1;
                        }else{
                            In.lNode = NN[i+1] % 2 == 0?NN[i+1] - 1:NN[i+1];
                            In.rNode = NN[i+1] % 2 == 0?NN[i+1]:NN[i+1] + 1;
                        }
                    }else{
                        In = StringToIn(batchFindReply.value(i));
                        //cout<<batchFindReply.value(i)<<endl;
                    }
                    if(In.Num != -1){
                        Ins.push_back(In);
                    }
                }
                
                //TODO：需要更多的边界讨论，例如Ins.size()>=2
                if(Ins.size()>=2){
                    I_n* p = &Ins[Ins.size()-1];
                    I_n* gp = &Ins[Ins.size()-2];
                    I_n sib;
                    if(p->lNode == cnt_i){
                        sib.Node = p->rNode;
                        if(p->rNode <= N){
                            sib.Num = 0;
                        }else{
                            sib.Num = p->rNum;
                        }
                    }else{
                        sib.Node = p->lNode;
                        if(p->lNode <= N){
                            sib.Num = 0;
                        }else{
                            sib.Num = p->lNum;
                        }
                    }

                    if(gp->Node > sn){
                        sn = gp->Node;
                    }

                    ST[w].cnt_d = cnt_d;
                    ST[w].sn = sn;

                    if(gp->lNode == p->Node){
                        gp->lNode = sib.Node;
                        gp->lNum = sib.Num;
                    }else{
                        gp->rNode = sib.Node;
                        gp->lNum = sib.Num;
                    }
                    p = nullptr;
                    gp = nullptr;
                }

                //这里删除那个父节点p，即置-1
                Ins[Ins.size()-1].Num = -1;
                //将In重新写入OD_tree
                ClientContext context2;
                ClientContext context3;
                ExecuteStatus exec_status1;
                ExecuteStatus exec_status2;
                std::unique_ptr <ClientWriterInterface<OMAPInsertMessage>> writer(stub_->batchOMAPInsert(&context2, &exec_status1));
                std::unique_ptr <ClientWriterInterface<UpdateRequestMessage_Rose_2>> writer2(stub_->batch_update_Rose_2(&context3, &exec_status2));
                for(int i=0;i<Ins.size()-1;i++){
                    if(Ins[i].lNode == Ins[i+1].Node){
                        Ins[i].lNum++;
                    }else if(Ins[i].rNode == Ins[i+1].Node){
                        //这里的if中有可能会是叶子节点，所以不能直接else
                        Ins[i].rNum++;
                    }
                    Ins[i].Num++;
                    //OD_tree[make_pair(w,Ins[i].Node)] = Ins[i];
                    writer->Write(gen_insertMessage(w,to_string(Ins[i].Node),1,InToString(Ins[i])));
                    // cout<<"发送n:"<<Ins[i].Node<<endl;
                    // cout<<"value:"<<InToString(Ins[i])<<endl;
                    // cout<<"num:"<<Ins[i].Num<<endl;
                    PRF_F(buf_PRF, K_f, w);
                    PRF.assign((char*) buf_PRF, 32);
                    std::string hash = Util::H1(PRF + std::to_string(Ins[i].Node) + std::to_string(Ins[i].Num));
                    kuprf.Eval(buf_kuprf, (unsigned char*)K_u.c_str(), hash);
                    //print_hex((unsigned char*)K_u.c_str(),K_u.length());
                    L.assign((char*) buf_kuprf, 33);
                    //print_hex((unsigned char*)L.c_str(),L.length());
                    C = encrypt_Rose_2(hash ,Ins[i].lNode,Ins[i].lNum,Ins[i].rNode,Ins[i].rNum);
                    D = Util::Xor(hash + "0", gen_zero_L(33, K_u, kuprf));
                    //send to server
                    UpdateRequestMessage_Rose_2 request = gen_update_request_Rose_2(L,C,D);
                    writer2->Write(request);
                }
                writer2->WritesDone();
                writer2->Finish();
                writer->Write(gen_insertMessage(w,to_string(Ins[Ins.size()-1].Node),1,InToString(Ins[Ins.size()-1])));//这是最后一个被删除的（置-1的）
                writer->WritesDone();
                writer->Finish();
            }
            return 0;
        }

        string encrypt_Rose_2(string in1, int lNode,int lNum,int rNode,int rNum){
            //总共长度32字节
            string res;
            res = to_string(lNode) + "*" + to_string(lNum) + "*" + to_string(rNode)+ "*" + to_string(rNum) + "*";
            int remain = 32 - res.length();
            res = res + string(remain,'#');
            res = Util::Xor(in1,res);
            return res;
        }

        

        UpdateRequestMessage_Rose_2 gen_update_request_Rose_2(string L,string C,string D) {
            try {
                UpdateRequestMessage_Rose_2 msg;
                msg.set_l(L);
                msg.set_c(C);
                msg.set_d(D);
                return msg;
            }
            catch (const CryptoPP::Exception &e) {
                std::cerr << "in gen_update_request_Rose_2() " << e.what() << std::endl;
                exit(1);
            }
        }

        search_token trapdoor_Rose_2(string keyword){
            search_token st;
            KUPRF kuprf;
            unsigned char buf_K_u[256];
            unsigned char buf_delta_k[256];
            unsigned char buf_tk[256];
            kuprf.key_gen(buf_K_u);
            kuprf.update_token(buf_delta_k, (unsigned char*)ST[keyword].K_u.c_str(), buf_K_u);
            st.K_u = ST[keyword].K_u;
            ST[keyword].K_u.assign((const char *)buf_K_u,32);
            ST[keyword].delta_k.assign((const char *)buf_delta_k,32);
            
            PRF_F(buf_tk, K_f, keyword);
            st.delta_k = ST[keyword].delta_k;
            st.tk.assign((const char*)buf_tk, 32);
            st.sn = ST[keyword].sn;
            st.cnt_d = ST[keyword].cnt_d;
            st.cnt_i = ST[keyword].cnt_i;
            return st;
        }

        std::string search_Rose_2(const std::string w){
            struct timeval t1, t2;
            logger::log(logger::INFO) << "client search_Rose_2(const std::string w):  " << std::endl;
            search_token st = trapdoor_Rose_2(w);
            SearchRequestMessage_Rose_2 request;
            request.set_k_u(st.K_u);
            request.set_delta_k(st.delta_k);
            request.set_tk(st.tk);
            request.set_sn(st.sn);
            request.set_cnt_d(st.cnt_d);
            request.set_cnt_i(st.cnt_i);

            ClientContext context;
            std::unique_ptr <ClientReaderInterface<SearchReply_Rose_2>> reader = stub_->search_Rose_2(&context, request);
            int counter = 0;
            SearchReply_Rose_2 reply;
            std::unordered_set <std::string> result;
            gettimeofday(&t1, NULL);
            while (reader->Read(&reply)) {
                //logger::log(logger::INFO) << reply.ind() << std::endl;
                counter++;
                result.insert(reply.c());
                //cout<<Util::str2hex(reply.c())<<endl;
            }
            logger::log(logger::INFO) << " search result counter: " << counter << std::endl;
            logger::log(logger::INFO) << " search set result: " << result.size() << std::endl;
            gettimeofday(&t2, NULL);
            //输出到日志文件
            logger::log_benchmark()<< "keyword: "+ w +" "+ std::to_string(counter)+" entries "+"search time: "
                               << ((t2.tv_sec - t1.tv_sec) * 1000000.0 + t2.tv_usec - t1.tv_usec) / 1000.0 << " ms"
                               << std::endl;
            //输出到终端
            logger::log(logger::INFO)<< "keyword: "+ w +" "+ std::to_string(counter)+" entries "+"search time: "
                                 << ((t2.tv_sec - t1.tv_sec) * 1000000.0 + t2.tv_usec - t1.tv_usec) / 1000.0 << " ms"
                                 << std::endl;
            return "OK";
        }

    };

} // namespace DistSSE

#endif // DISTSSE_CLIENT_H
