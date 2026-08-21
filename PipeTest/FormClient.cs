using H.Pipes;
using System;
using System.Windows.Forms;

namespace WindowsFormsApp
{
    public partial class FormClient : Form
    {
        private string PipeName { get; }
        private PipeClient<string> Client { get; }

        public FormClient(string pipeName)
        {
            PipeName = pipeName;

            InitializeComponent();

            Client = new PipeClient<string>(PipeName);
            Client.MessageReceived += (o, args) => AddLine("MessageReceived: " + args.Message);
            Client.Disconnected += (o, args) => AddLine("Disconnected from server");
            Client.Connected += (o, args) => AddLine("Connected to server");
            Client.ExceptionOccurred += (o, args) => OnExceptionOccurred(args.Exception);
        }

        private void button1_Click(object sender, EventArgs e)
        {
            try
            {
                AddLine("Client connecting...");

                Client.Connect();
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }
        }
        private void OnExceptionOccurred(Exception exception)
        {
            Console.WriteLine($"Exception: {exception}");
            //AddLine($"Exception: {exception}");
        }

        private void AddLine(string text)
        {
            richTextBoxMessages.Invoke(new Action(delegate
            {
                richTextBoxMessages.Text += $@"{text}{Environment.NewLine}";
            }));
        }

        private void ButtonSend_Click(object sender, EventArgs e)
        {
            if (string.IsNullOrWhiteSpace(textBoxMessage.Text))
            {
                return;
            }

            try
            {
                if (!Client.IsConnected)
                {
                    AddLine("Client is not connected");
                    return;
                }

                Client.Write(textBoxMessage.Text);
            }
            catch (Exception exception)
            {
                OnExceptionOccurred(exception);
            }

            textBoxMessage.Invoke(new Action(delegate
            {
                textBoxMessage.Text = "";
            }));
        }

        private void FormClient_FormClosed(object sender, FormClosedEventArgs e)
        {
            Client.Disconnect();
        }
    }
}
