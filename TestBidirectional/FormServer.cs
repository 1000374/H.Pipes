using System;
using System.Collections.Generic;
using System.Runtime.Remoting.Messaging;
using System.Windows.Forms;
using H.Formatters;
using H.Pipes;
using H.Pipes.Bidirectional;

namespace WindowsFormsApp
{
    public sealed partial class FormServer : Form
    {
        private string PipeName { get; }
        IPipeBiDiServer server1 = null;
        UILogger uILogger;
        public FormServer(string pipeName)
        {
            PipeName = pipeName;
            InitializeComponent();
            uILogger = new UILogger(richTextBoxMessages);
        }


        private void ButtonSend_Click(object sender, EventArgs e)
        {
            if (string.IsNullOrWhiteSpace(textBoxMessage.Text))
            {
                return;
            }
            var txt = comboBox1.Text;
            if (!string.IsNullOrEmpty(txt))
            {
                // 服务端调用客户端（需要获取clientId）
                var reverseResult = server1.SendRequestToClient<IpcMsg, IpcMsg>(
                     txt, "clientTopic", new IpcMsg() { MsgId = "uuid", MsgType = "1", Msg = $"{textBoxMessage.Text} {txt}" }, TimeSpan.FromSeconds(10));
                uILogger.Info(reverseResult.Msg);
            }
        }

        private void btnStart_Click(object sender, EventArgs e)
        {
            server1 = new PipeBiDiServer(new UILogger(richTextBoxMessages));
            server1.StartServer(PipeName, "serviceKey");

            // 服务端处理器
            server1.RegisterRequestHandler<IpcMsg, IpcMsg>("serviceTpoic", msg =>
            {
                uILogger.Info($"客户端消息： {msg.Msg}");
                //router.Dispatch(topic, msg);
                switch (msg.MsgType)
                {
                    default:
                        msg.Msg = $"{msg.Msg} 服务端返回了";
                        break;
                }
                return msg;
            });
            server1.OnClientConnected += (s, id) =>
            {
                uILogger.Info($"{id} connected!");
                comboBox1.BeginInvoke(new Action(() =>
                {
                    comboBox1.Items.Add(id);
                }));
            };
            server1.OnClientDisconnected += (s, id) =>
            {
                comboBox1.BeginInvoke(new Action(() =>
                {
                    comboBox1.Items.Remove(id);
                }));
               
            };
        }


        private void FormServer_FormClosed(object sender, FormClosedEventArgs e)
        {
            server1.Dispose();
        }
    }
    [Serializable]
    public class IpcMsg
    {
        public string MsgType { get; set; }

        public string MsgId { get; set; }

        public string Msg { get; set; }
    }
    public class UILogger : IRpcLogger
    {
        RichTextBox _richTextBox;
        public UILogger(RichTextBox richTextBox) { _richTextBox = richTextBox; }

        public void Debug(string message)
        {
            LogInformation(message);
        }

        public void Error(string message, Exception exception)
        {
            LogInformation(message + exception.ToString());
        }

        public void Info(string message)
        {
            LogInformation(message);
        }

        private void LogInformation(string message)
        {
            if (this._richTextBox.InvokeRequired)
            {

                _richTextBox.BeginInvoke(new Action(() =>
                {
                    _richTextBox.AppendText(message + Environment.NewLine);
                }));
            }
            else
            {
                _richTextBox.AppendText(message + Environment.NewLine);
            }
        }
    }
}
